import json
import sys

sys.path.insert(0, "src")
from sourcing.store import EventStore

store = EventStore()
feed = json.load(open("samples/synthetic_feed.json"))
print("record     :", store.record(feed["messages"], feed["cursor"]))
print("redelivery :", store.record(feed["messages"], feed["cursor"]))
print("projected  :", store.project(), "events")
print("score now  :", store.query("9001:demo")["score"])
print("score at v2:", store.load("9001:demo", up_to=2)["score"])
before = store.query("9001:demo")
store.rebuild()
print("rebuild ok :", store.query("9001:demo") == before)
