"""One node of the chat. Three copies of this program run as node-a, node-b and node-c."""
import json
import os
import queue
import threading
import time
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

NODE_ID = os.environ["NODE_ID"]                 # e.g. "node-a"
PEERS = os.environ["PEERS"].split(",")          # e.g. ["node-b:8000", "node-c:8000"]
PEER_NAMES = [p.split(":")[0] for p in PEERS]   # e.g. ["node-b", "node-c"]

RUN_ID = uuid.uuid4().hex                       # new after every start, because message numbers start from 1 again

lock = threading.Lock()                         # protects everything below


# ---------- Sending to other nodes ----------

class Channel:
    """Sends messages to one peer, one at a time and in order. Repeats each one until the peer confirms it."""

    def __init__(self, address):
        self.url = f"http://{address}/internal"
        self.next_seq = 1
        self.queue = queue.Queue()
        threading.Thread(target=self.run, daemon=True).start()

    def send(self, message):
        """Only puts the message into the queue. Call it while holding the lock."""
        self.queue.put({**message, "sender": NODE_ID, "run": RUN_ID, "seq": self.next_seq})
        self.next_seq += 1

    def run(self):
        while True:
            data = json.dumps(self.queue.get()).encode()
            while not self.delivered(data):
                time.sleep(0.2)

    def delivered(self, data):
        try:
            with urllib.request.urlopen(urllib.request.Request(self.url, data), timeout=1) as r:
                return r.status == 200
        except OSError:                         # refused, timeout, network is cut
            return False


channels = {name: Channel(address) for name, address in zip(PEER_NAMES, PEERS)}
last_seq = {}                                   # (peer, its run) -> number of the last message we took from it


def receive(message):
    """A message from another node. A repeated one has an old number and is ignored."""
    with lock:
        source = (message["sender"], message["run"])
        if message["seq"] <= last_seq.get(source, 0):
            return
        last_seq[source] = message["seq"]
        if message["type"] == "chat":
            receive_chat(message["chat"], message["seen"])
        elif message["type"] == "write":
            keep(message["key"], message["version"])
        elif message["type"] == "money":
            receive_money(message["sender"], message["amount"])
        elif message["type"] == "marker":
            receive_marker(message["sender"], message["snapshot"])


# ---------- Chat ----------

log = []                                        # messages in the order this node received them
lamport = 0
vector = {name: 0 for name in [NODE_ID, *PEER_NAMES]}
shown = {name: 0 for name in vector}            # how many messages from each node are in the log
waiting = []                                    # (chat, seen): arrived too early, something before them is missing


def say(text):
    global lamport
    with lock:
        lamport += 1
        vector[NODE_ID] += 1
        chat = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector)}
        seen = dict(shown)                      # what this node had in the log before this message
        show(chat)
        for channel in channels.values():
            channel.send({"type": "chat", "chat": chat, "seen": seen})


def show(chat):
    log.append(chat)
    shown[chat["from"]] += 1


def receive_chat(chat, seen):
    """Show every waiting message whose earlier messages are already here. Showing one can unlock another."""
    waiting.append((chat, seen))
    while ready := next((w for w in waiting if can_show(w[1])), None):
        waiting.remove(ready)
        count_as_received(ready[0])
        show(ready[0])


def can_show(seen):
    return all(shown[name] >= count for name, count in seen.items())


def count_as_received(chat):
    global lamport
    lamport = max(lamport, chat["lamport"]) + 1
    for name, count in chat["vc"].items():
        vector[name] = max(vector[name], count)
    vector[NODE_ID] += 1


# ---------- Key-value store ----------

store = {}                                      # key -> versions that no other version replaced
own_counter = {}                                # key -> last counter this node used for this key


def before_or_equal(x, y):
    """True if a version with clock y already includes everything in a version with clock x."""
    return all(y.get(name, 0) >= count for name, count in x.items())


def put(key, value, context):
    with lock:
        own_counter[key] = max(own_counter.get(key, 0), context.get(NODE_ID, 0)) + 1
        version = {"value": value, "vc": {**context, NODE_ID: own_counter[key]}}
        keep(key, version)
        for channel in channels.values():
            channel.send({"type": "write", "key": key, "version": version})


def keep(key, new):
    """Add a version, unless we have the same or a later one. Remove the versions that it replaces."""
    versions = store.get(key, [])
    if any(before_or_equal(new["vc"], v["vc"]) for v in versions):
        return
    store[key] = [v for v in versions if not before_or_equal(v["vc"], new["vc"])] + [new]


# ---------- Bank and Chandy-Lamport snapshot ----------

balance = 1000
snapshots = {}                                  # id -> {"balance", "in_flight", "open": peers whose marker is missing}


def transfer(to, amount):
    global balance
    with lock:
        if to not in channels or not isinstance(amount, int) or not 0 < amount <= balance:
            return False
        balance -= amount
        channels[to].send({"type": "money", "amount": amount})
        return True


def receive_money(sender, amount):
    """Money that arrives after we recorded our balance, but before the sender's marker, was in flight."""
    global balance
    balance += amount
    for snapshot in snapshots.values():
        if sender in snapshot["open"]:
            snapshot["in_flight"][sender].append(amount)


def start_snapshot():
    snapshot_id = uuid.uuid4().hex
    with lock:
        record(snapshot_id)
    return snapshot_id


def record(snapshot_id):
    """Record the own balance and send a marker to every peer, before any later money."""
    snapshots[snapshot_id] = {"balance": balance, "in_flight": {name: [] for name in PEER_NAMES}, "open": set(PEER_NAMES)}
    for channel in channels.values():
        channel.send({"type": "marker", "snapshot": snapshot_id})


def receive_marker(sender, snapshot_id):
    if snapshot_id not in snapshots:            # the first marker: this node joins the snapshot now
        record(snapshot_id)
    snapshots[snapshot_id]["open"].remove(sender)   # everything the sender sent before the marker is here


def snapshot_result(snapshot_id):
    with lock:
        s = snapshots.get(snapshot_id)
        return s and {"done": not s["open"], "balance": s["balance"],
                      "in_flight": {name: list(amounts) for name, amounts in s["in_flight"].items()}}


# ---------- HTTP ----------

class Handler(BaseHTTPRequestHandler):
    timeout = 5                                 # do not wait forever for a client that was cut off

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def key(self):
        """The key in /kv/<key>, or None for other paths."""
        return urllib.parse.unquote(self.path[len("/kv/"):]) if self.path.startswith("/kv/") else None

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})
        if self.path == "/log":
            with lock:
                messages = list(log)
            return self.reply(200, {"messages": messages})
        if self.key():
            with lock:
                versions = store.get(self.key(), [])
            return self.reply(200, {"versions": versions})
        if self.path == "/balance":
            return self.reply(200, {"balance": balance})
        if self.path.startswith("/snapshot/"):
            result = snapshot_result(self.path[len("/snapshot/"):])
            return self.reply(200, result) if result else self.reply(404, {"error": "unknown snapshot"})
        self.reply(404, {"error": "not found"})

    def do_POST(self):
        if self.path == "/internal":
            receive(self.body())
            return self.reply(200, {"ok": True})
        if self.path == "/say":
            say(self.body()["text"])
            return self.reply(200, {"ok": True})
        if self.path == "/transfer":
            body = self.body()
            ok = transfer(body.get("to"), body.get("amount"))
            return self.reply(200 if ok else 400, {"ok": ok})
        if self.path == "/snapshot":
            return self.reply(200, {"id": start_snapshot()})
        self.reply(404, {"error": "not found"})

    def do_PUT(self):
        if self.key():
            body = self.body()
            put(self.key(), body["value"], body.get("context") or {})
            return self.reply(200, {"ok": True})
        self.reply(404, {"error": "not found"})

    def log_message(self, *args):
        pass


class Server(ThreadingHTTPServer):
    request_queue_size = 128                    # the default of 5 is small for many clients at once


if __name__ == "__main__":
    Server(("0.0.0.0", 8000), Handler).serve_forever()
