[![Sports Data Event Sourcing by Orbistats](assets/banner.png)](https://orbistats.com/)

# Sports Data Event Sourcing

**Store what happened, not just where things stand.**

A reference implementation of event sourcing and CQRS for sports data: an append-only event store, optimistic concurrency, time travel and rebuildable read models. Python standard library and SQLite, maintained by [Orbistats](https://orbistats.com/).

[Quickstart](#quickstart) · [Architecture](#architecture) · [Events](#events) · [Using a live feed](#using-a-live-feed) · [About Orbistats](#about-orbistats)

---

## Table of contents

1. [What is event sourcing](#what-is-event-sourcing)
2. [Why sports data suits it](#why-sports-data-suits-it)
3. [Core concepts](#core-concepts)
4. [Architecture](#architecture)
5. [Events](#events)
6. [Guarantees](#guarantees)
7. [When not to use it](#when-not-to-use-it)
8. [Quickstart](#quickstart)
9. [Using a live feed](#using-a-live-feed)
10. [Production guidance](#production-guidance)
11. [Limitations](#limitations)
12. [Roadmap](#roadmap)
13. [About Orbistats](#about-orbistats)

## What is event sourcing

A typical database overwrites. When a score goes from 0-0 to 1-0, the earlier value is gone. Event sourcing instead appends a fact, "score changed to 1-0", and derives the current score by replaying facts in order.

The history is the source of truth. Every table you query is a view that can be thrown away and rebuilt.

## Why sports data suits it

| Question | Overwrite model | Event-sourced model |
|---|---|---|
| What is the score now? | Easy | Easy, through a read model |
| What did we know at an earlier point? | Lost | Replay up to that version |
| Was a score corrected? | Lost | Both facts are recorded |
| Why did a screen show that value? | Guesswork | Inspect the stream |
| Can we add a new report on old matches? | Only if the data was kept | Replay into a new view |

## Core concepts

**Event.** An immutable fact, named in the past tense.

**Stream.** The ordered events for one thing, here one event ID and data type.

**Version.** An event's position in its stream.

**Command side.** Decides which new facts to record.

**Projection.** Code that turns events into a view.

**Read model.** The view your application queries.

**CQRS.** Keeping the write model and the read model separate.

**Optimistic concurrency.** A write states the version it expects; if the stream has moved, it is refused.

**Replay.** Recomputing state from stored events.

## Architecture

```mermaid
flowchart LR
    F[Feed messages] --> D[decide: what changed?]
    D --> E[(Append-only event store)]
    E --> L[load: replay one stream]
    L --> D
    E --> P[project]
    P --> R[(Scoreboard read model)]
    R --> Q[Queries]
```

Recording a batch stores its events, message fingerprints and feed cursor in **one transaction**. The read model updates when you call `project()`, so it can briefly lag behind.

## Events

| Event | Data | Recorded when |
|---|---|---|
| `ScoreChanged` | time, home and away totals | The score differs from current state |
| `MarketChanged` | time, market name, open flag, prices | A market's flag or prices differ |

These are names defined by this project from message contents. They are **not** event types published by the Orbistats API.

## Guarantees

- Events cannot be updated or deleted through SQL; triggers refuse it.
- A stream cannot have two events with the same version.
- Redelivered messages add nothing.
- Messages older than the stream's latest event add nothing.
- Rebuilding the read model from the same events gives the same result.

Triggers guard against mistakes, not against someone with full database access.

## When not to use it

If you only ever need the latest score, a simple upsert is cheaper to run and easier to understand. Event sourcing adds storage, schema evolution duties and eventual consistency. Use it when history, audit or replay has real value.

## Quickstart

Requires Python 3.10 or newer. No third-party packages.

```bash
git clone https://github.com/orbistats/sports-data-event-sourcing.git
cd sports-data-event-sourcing
python demo.py
python -m unittest discover -s tests -v
```

Output with **synthetic** data:

```text
record     : {'events': 4, 'duplicate': 0, 'unchanged': 0, 'rejected': 0}
redelivery : {'events': 0, 'duplicate': 4, 'unchanged': 0, 'rejected': 0}
projected  : 4 events
score now  : [0, 0]
score at v2: [1, 0]
rebuild ok : True
```

## Using a live feed

`record()` accepts the `messages` and `cursor` shown in the [Orbistats quickstart guide](https://docs.orbistats.com/getting-started/quickstart.html). Fetch them server-side with your `X-Customer-Key`, then:

```python
from sourcing.store import EventStore

store = EventStore("events.db")
# body = response from /api/customer/provider-data?since=<store.cursor>
store.record(body["messages"], body["cursor"])
store.project()
```

Run it with `src` on your `PYTHONPATH`. The HTTP polling loop is not included. See the [API reference](https://docs.orbistats.com/api-reference/) and [request access](https://orbistats.com/request-access.html).

## Production guidance

- Consider PostgreSQL or a dedicated event store for concurrent writers.
- Add snapshots once replaying a long stream becomes slow.
- Never edit old events. Add new types or schema versions and convert old ones when reading.
- Monitor the gap between the latest event and the projection position.
- Check your data licence before keeping history, and set a retention policy. Immutability conflicts with deletion duties, so plan archival or encryption-based erasure early.

## Limitations

- Single writer; concurrent access to one database file is not tested.
- Rejected messages are counted but not stored.
- A market absent from a message is left unchanged.
- Late messages are not kept as history.
- Lateness is judged against the last stored change. A message with no changes does not advance that time, so a delayed message older than it, but newer than the last change, would still be applied.
- Every load replays the whole stream.
- Not tested against a live account.

## Roadmap

- [ ] Snapshots
- [ ] Event upcasting
- [ ] PostgreSQL backend
- [ ] Rejected-message store
- [ ] Publishing events to a message broker

---

## About Orbistats

[Orbistats](https://orbistats.com/) is a sports data and odds API provider offering live scores, fixtures, statistics, historical data and odds across 13 sport categories, delivered over REST and WebSocket. Coverage varies by sport, competition, data type and account, so confirm what your plan includes.

### Products

| Product | What it is for |
|---|---|
| [Sports Data API](https://orbistats.com/api/sports-data-api.html) | Fixtures, results and team data |
| [Live Scores API](https://orbistats.com/api/live-scores-api.html) | Real-time scores and match events |
| [Sports Statistics API](https://orbistats.com/api/sports-statistics-api.html) | Team and player statistics |
| [Odds API](https://orbistats.com/api/odds-api.html) | Pre-match and live betting odds |
| [Historical Sports Data](https://orbistats.com/api/historical-sports-data-api.html) | Research and backtesting |
| [WebSocket API](https://orbistats.com/api/websocket-api.html) | Streaming live updates |
| [Webhooks](https://orbistats.com/api/webhooks-api.html) | Forwarding feed events to your endpoint |

### Sports

[Football](https://orbistats.com/sports/football.html) · [Cricket](https://orbistats.com/sports/cricket.html) · [Basketball](https://orbistats.com/sports/basketball.html) · [Tennis](https://orbistats.com/sports/tennis.html) · [Baseball](https://orbistats.com/sports/baseball.html) · [Ice Hockey](https://orbistats.com/sports/ice-hockey.html) · [American Football](https://orbistats.com/sports/american-football.html) · [Esports](https://orbistats.com/sports/esports.html) · [Combat Sports](https://orbistats.com/sports/combat-sports.html) · [Volleyball](https://orbistats.com/sports/volleyball.html) · [Handball](https://orbistats.com/sports/handball.html) · [Golf](https://orbistats.com/sports/golf.html) · [Horse Racing](https://orbistats.com/sports/horse-racing.html)

### Developer resources

[Documentation](https://docs.orbistats.com/) · [Sandbox](https://docs.orbistats.com/testing-and-sandbox/) · [Code examples](https://docs.orbistats.com/code-examples/) · [SDKs](https://docs.orbistats.com/sdks.html) · [Changelog](https://docs.orbistats.com/changelog.html) · [Service status](https://status.orbistats.com/) · [Pricing](https://orbistats.com/pricing.html)

## Contributing and security

Issues and pull requests are welcome. Add a test for every behaviour change, and use synthetic data only. Report vulnerabilities privately as described in [SECURITY.md](SECURITY.md).

## License

Code is released under the [MIT License](LICENSE). The licence does not grant rights to Orbistats data or trademarks; see [data licensing](https://orbistats.com/data-licensing.html).

