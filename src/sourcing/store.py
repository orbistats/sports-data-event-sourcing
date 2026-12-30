"""Append-only event store with a CQRS read model, on SQLite."""
import hashlib
import json
import sqlite3
from datetime import datetime

SCHEMA = """
CREATE TABLE IF NOT EXISTS events(
  position INTEGER PRIMARY KEY AUTOINCREMENT,
  stream TEXT NOT NULL, version INTEGER NOT NULL,
  type TEXT NOT NULL, schema_version INTEGER NOT NULL, data TEXT NOT NULL,
  UNIQUE(stream, version));
CREATE TRIGGER IF NOT EXISTS no_update BEFORE UPDATE ON events
  BEGIN SELECT RAISE(ABORT, 'events are immutable'); END;
CREATE TRIGGER IF NOT EXISTS no_delete BEFORE DELETE ON events
  BEGIN SELECT RAISE(ABORT, 'events are immutable'); END;
CREATE TABLE IF NOT EXISTS seen(fingerprint TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS cursor(id INTEGER PRIMARY KEY CHECK(id=1), value TEXT);
CREATE TABLE IF NOT EXISTS scoreboard(stream TEXT PRIMARY KEY, body TEXT);
CREATE TABLE IF NOT EXISTS projection(id INTEGER PRIMARY KEY CHECK(id=1), position INTEGER);
"""


class Conflict(Exception):
    """Another writer appended to the stream first."""


def evolve(state, kind, data):
    """Pure function: previous state + one event = next state."""
    state = {"score": state.get("score"), "markets": dict(state.get("markets", {})),
             "at": data["at"]}
    previous = state["score"], state["markets"]
    if kind == "ScoreChanged":
        state["score"] = data["score"]
    elif kind == "MarketChanged":
        state["markets"][data["name"]] = {"open": data["open"], "prices": data["prices"]}
    else:
        raise ValueError(f"unknown event type: {kind}")
    return state


def decide(state, message):
    """Turn a feed message into the facts that actually changed."""
    data = message["data"]
    at = datetime.strptime(message["createdAt"], "%d.%m.%Y, %H:%M:%S").isoformat()
    if state.get("at") and at < state["at"]:
        return []  # late message
    events = []
    score = data.get("score")
    if isinstance(score, dict):
        value = [score.get("totalHomeScore"), score.get("totalAwayScore")]
        if value != state.get("score"):
            events.append(("ScoreChanged", {"at": at, "score": value}))
    for market in data.get("markets") or []:
        is_open = market.get("open") is True
        prices = {f'{b["name"]}|{(b.get("line") or "").strip()}': b["price"]
                  for b in market.get("bets") or [] if is_open and b.get("price")}
        value = {"open": is_open, "prices": prices}
        name = market["providerMarket"]
        if value != state.get("markets", {}).get(name):
            events.append(("MarketChanged", {"at": at, "name": name, **value}))
    return events


class EventStore:
    def __init__(self, path=":memory:"):
        self.db = sqlite3.connect(path)
        self.db.executescript(SCHEMA)

    # Write side
    def append(self, stream, expected_version, events):
        with self.db:
            self._append(stream, expected_version, events)

    def _append(self, stream, expected_version, events):
        if self.version(stream) != expected_version:
            raise Conflict(f"{stream}: expected version {expected_version}")
        for number, (kind, data) in enumerate(events, expected_version + 1):
            try:
                self.db.execute(
                    "INSERT INTO events(stream,version,type,schema_version,data) "
                    "VALUES(?,?,?,1,?)", (stream, number, kind, json.dumps(data)))
            except sqlite3.IntegrityError as exc:
                raise Conflict(str(exc)) from exc

    def record(self, messages, cursor):
        """Store new facts and the feed cursor in one transaction."""
        stats = {"events": 0, "duplicate": 0, "unchanged": 0, "rejected": 0}
        with self.db:
            for message in messages:
                try:
                    raw = json.dumps(message, sort_keys=True).encode()
                    mark = hashlib.sha256(raw).hexdigest()
                    if self.db.execute("SELECT 1 FROM seen WHERE fingerprint=?",
                                       (mark,)).fetchone():
                        stats["duplicate"] += 1
                        continue
                    data = message["data"]
                    if data["orbistatsId"] is None:
                        raise ValueError("missing identity")
                    stream = f'{data["orbistatsId"]}:{data["dataType"]}'
                    events = decide(self.load(stream), message)
                except (KeyError, TypeError, ValueError, AttributeError):
                    stats["rejected"] += 1
                    continue
                self._append(stream, self.version(stream), events)
                self.db.execute("INSERT INTO seen VALUES(?)", (mark,))
                stats["events"] += len(events)
                stats["unchanged"] += not events
            self.db.execute("INSERT OR REPLACE INTO cursor VALUES(1,?)",
                            (json.dumps(cursor),))
        return stats

    @property
    def cursor(self):
        row = self.db.execute("SELECT value FROM cursor").fetchone()
        return json.loads(row[0]) if row else 0

    def version(self, stream):
        return self.db.execute("SELECT COALESCE(MAX(version),0) FROM events WHERE stream=?",
                               (stream,)).fetchone()[0]

    def load(self, stream, up_to=None):
        """Rebuild state from history, optionally as of an earlier version."""
        state = {}
        rows = self.db.execute(
            "SELECT type,data FROM events WHERE stream=? AND version<=? ORDER BY version",
            (stream, up_to if up_to is not None else 2**62))
        for kind, data in rows:
            state = evolve(state, kind, json.loads(data))
        return state

    # Read side
    def project(self):
        """Bring the scoreboard up to date. Returns the number of events applied."""
        with self.db:
            row = self.db.execute("SELECT position FROM projection").fetchone()
            position, count = (row[0] if row else 0), 0
            rows = self.db.execute(
                "SELECT position,stream,type,data FROM events WHERE position>? "
                "ORDER BY position", (position,)).fetchall()
            for position, stream, kind, data in rows:
                state = evolve(self.query(stream) or {}, kind, json.loads(data))
                self.db.execute("INSERT OR REPLACE INTO scoreboard VALUES(?,?)",
                                (stream, json.dumps(state)))
                count += 1
            self.db.execute("INSERT OR REPLACE INTO projection VALUES(1,?)", (position,))
        return count

    def query(self, stream):
        row = self.db.execute("SELECT body FROM scoreboard WHERE stream=?",
                              (stream,)).fetchone()
        return json.loads(row[0]) if row else None

    def rebuild(self):
        with self.db:
            self.db.execute("DELETE FROM scoreboard")
            self.db.execute("DELETE FROM projection")
        return self.project()
