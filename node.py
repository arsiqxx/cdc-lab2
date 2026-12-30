import http.client
import json
import os
import queue
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

NODE_ID = os.environ["NODE_ID"]
PEERS = {p.split(":")[0]: p for p in os.environ["PEERS"].split(",")}

TIMEOUT = 1.0
RETRY_PAUSE = 0.2

lock = threading.Lock()


outbox = {p: queue.Queue() for p in PEERS}
last_seq = {p: 0 for p in PEERS}


def send(peer, kind, data):
    outbox[peer].put((kind, data))


def send_all(kind, data):
    for peer in PEERS:
        send(peer, kind, data)


def post(address, body):
    conn = http.client.HTTPConnection(address, timeout=TIMEOUT)
    try:
        conn.request("POST", "/internal", body, {"Content-Type": "application/json"})
        return conn.getresponse().status == 200
    except (OSError, http.client.HTTPException):
        return False
    finally:
        conn.close()


def sender(peer):
    seq = 0
    while True:
        kind, data = outbox[peer].get()
        seq += 1
        body = json.dumps({"from": NODE_ID, "seq": seq, "kind": kind, "data": data})
        while not post(PEERS[peer], body):
            time.sleep(RETRY_PAUSE)


def receive(msg):
    peer = msg["from"]
    with lock:
        if msg["seq"] <= last_seq[peer]:
            return
        last_seq[peer] = msg["seq"]
        RECEIVERS[msg["kind"]](peer, msg["data"])


def before(x, y):
    nodes = x.keys() | y.keys()
    return (all(x.get(n, 0) <= y.get(n, 0) for n in nodes)
            and any(x.get(n, 0) < y.get(n, 0) for n in nodes))


def same(x, y):
    return all(x.get(n, 0) == y.get(n, 0) for n in x.keys() | y.keys())


def maximum(x, y):
    return {n: max(x.get(n, 0), y.get(n, 0)) for n in x.keys() | y.keys()}


log = []
shown = {}
waiting = []
lamport = 0
vector = {NODE_ID: 0}


def show(msg):
    log.append(msg)
    shown[msg["from"]] = shown.get(msg["from"], 0) + 1


def say(text):
    global lamport
    with lock:
        lamport += 1
        vector[NODE_ID] += 1
        msg = {"text": text, "from": NODE_ID, "lamport": lamport, "vc": dict(vector), "seen": dict(shown)}
        show(msg)
        send_all("chat", msg)
        return msg


def ready(msg):
    return all(shown.get(n, 0) >= count for n, count in msg["seen"].items())


def receive_chat(peer, msg):
    global lamport, vector
    waiting.append(msg)
    while True:
        msg = next((m for m in waiting if ready(m)), None)
        if msg is None:
            return
        waiting.remove(msg)
        lamport = max(lamport, msg["lamport"]) + 1
        vector = maximum(vector, msg["vc"])
        vector[NODE_ID] += 1
        show(msg)


def get_log():
    with lock:
        return {"messages": [{k: m[k] for k in ("text", "from", "lamport", "vc")} for m in log]}


store = {}
used = {}


def add_version(key, new):
    versions = store.get(key, [])
    if any(same(new["vc"], v["vc"]) or before(new["vc"], v["vc"]) for v in versions):
        return
    store[key] = [v for v in versions if not before(v["vc"], new["vc"])] + [new]


def put(key, value, context):
    with lock:
        used[key] = max(used.get(key, 0), context.get(NODE_ID, 0)) + 1
        new = {"value": value, "vc": {**context, NODE_ID: used[key]}}
        add_version(key, new)
        send_all("store", {"key": key, "version": new})
        return new


def receive_store(peer, data):
    add_version(data["key"], data["version"])


def get(key):
    with lock:
        return {"versions": list(store.get(key, []))}


balance = 1000
snapshots = {}


def transfer(to, amount):
    global balance
    if to not in PEERS or type(amount) is not int or amount <= 0:
        raise ValueError("need another node in 'to' and a positive whole 'amount'")
    with lock:
        if amount > balance:
            raise ValueError("not enough money")
        balance -= amount
        send(to, "transfer", amount)
        return {"balance": balance}


def receive_transfer(peer, amount):
    global balance
    balance += amount
    for s in snapshots.values():
        if peer in s["open"]:
            s["in_flight"][peer].append(amount)


def record(sid):
    snapshots[sid] = {"balance": balance, "in_flight": {p: [] for p in PEERS}, "open": set(PEERS)}
    send_all("marker", sid)


def start_snapshot():
    sid = uuid.uuid4().hex
    with lock:
        record(sid)
    return {"id": sid}


def receive_marker(peer, sid):
    if sid not in snapshots:
        record(sid)
    snapshots[sid]["open"].discard(peer)


def get_balance():
    with lock:
        return {"balance": balance}


def get_snapshot(sid):
    with lock:
        s = snapshots.get(sid)
        return s and {"done": not s["open"], "balance": s["balance"],
                      "in_flight": {p: list(amounts) for p, amounts in s["in_flight"].items()}}


RECEIVERS = {"chat": receive_chat, "store": receive_store, "transfer": receive_transfer, "marker": receive_marker}


class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def answer(self, route):
        try:
            result = route()
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            return self.reply(400, {"error": f"{type(e).__name__}: {e}"})
        if result is None:
            return self.reply(404, {"error": "not found"})
        self.reply(200, result)

    def do_GET(self):
        self.answer(self.route_get)

    def do_POST(self):
        self.answer(self.route_post)

    def do_PUT(self):
        self.answer(self.route_put)

    def route_get(self):
        if self.path == "/health":
            return {"node": NODE_ID}
        if self.path == "/log":
            return get_log()
        if self.path == "/balance":
            return get_balance()
        if self.path.startswith("/kv/"):
            return get(unquote(self.path.removeprefix("/kv/")))
        if self.path.startswith("/snapshot/"):
            return get_snapshot(self.path.removeprefix("/snapshot/"))

    def route_post(self):
        body = self.body()
        if self.path == "/internal":
            receive(body)
            return {"ok": True}
        if self.path == "/say":
            return say(body["text"])
        if self.path == "/transfer":
            return transfer(body["to"], body["amount"])
        if self.path == "/snapshot":
            return start_snapshot()

    def route_put(self):
        body = self.body()
        if self.path.startswith("/kv/"):
            return put(unquote(self.path.removeprefix("/kv/")), body["value"], body.get("context") or {})

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    for name in PEERS:
        threading.Thread(target=sender, args=(name,), daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
