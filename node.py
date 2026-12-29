"""One in-memory node. Start one FIFO sender for each outgoing channel."""
import json
import os
import threading
import time
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import Queue
from urllib.parse import unquote, urlsplit
from uuid import uuid4


def deliver(address, outbox):
    while True:
        packet = outbox.get()
        data = json.dumps(packet).encode()
        while True:
            conn = HTTPConnection(address, timeout=0.8)
            try:
                conn.request("POST", "/peer", data, {"Content-Type": "application/json"})
                reply = conn.getresponse()
                reply.read()
                if reply.status == 200:
                    break
            except (OSError, HTTPException):
                pass
            finally:
                conn.close()
            time.sleep(0.1)
        outbox.task_done()


def covers(x, y):
    """True when x includes all writes represented by y."""
    return all(x.get(peer, 0) >= count for peer, count in y.items())


class Node:
    def __init__(self, name, peers):
        self.name = name
        self.lock = threading.Lock()
        self.outbox = {peer: Queue() for peer in peers}
        self.received = set()
        self.log = []
        self.lamport = 0
        self.vc = {name: 0}
        self.seen = {}
        self.pending = []
        self.store = {}
        self.writes = {}
        self.balance = 1000
        self.snapshots = {}
        self.recording = {}

    def send(self, kind, data, target=None):
        packet = {"id": uuid4().hex, "from": self.name, "kind": kind, "data": data}
        for peer in self.outbox:
            if target is None or target == peer:
                self.outbox[peer].put(packet)

    def say(self, text):
        self.lamport += 1
        self.vc[self.name] += 1
        msg = {"from": self.name, "text": text, "lamport": self.lamport,
               "vc": self.vc.copy()}
        self.send("chat", {"msg": msg, "seen": self.seen.copy()})
        self.show(msg)

    def show(self, msg):
        author = msg["from"]
        self.log.append(msg)
        self.seen[author] = self.seen.get(author, 0) + 1

    def release_ready(self):
        # Only visible messages count as clock events.
        while self.pending:
            for item in self.pending:
                if covers(self.seen, item["seen"]):
                    self.pending.remove(item)
                    msg = item["msg"]
                    self.lamport = max(self.lamport, msg["lamport"]) + 1
                    for peer, count in msg["vc"].items():
                        self.vc[peer] = max(count, self.vc.get(peer, 0))
                    self.vc[self.name] += 1
                    self.show(msg)
                    break
            else:
                return

    def merge(self, key, version):
        old = self.store.get(key, [])
        vc = version["vc"]
        if any(covers(v["vc"], vc) for v in old):
            return
        self.store[key] = [v for v in old if not covers(vc, v["vc"])] + [version]

    def put(self, key, value, context):
        # Only the client's context tells us which versions it has read.
        if not isinstance(context, dict) or any(
            type(v) is not int or v < 0 for v in context.values()
        ):
            raise ValueError("invalid context")
        vc = context.copy()
        count = max(self.writes.get(key, 0), vc.get(self.name, 0)) + 1
        vc[self.name] = self.writes[key] = count
        version = {"value": value, "vc": vc}
        self.merge(key, version)
        self.send("write", {"key": key, "version": version})

    def start_snapshot(self, sid):
        # Markers enter the same FIFO queues as transfers, under the same lock.
        self.snapshots[sid] = {
            "done": not self.outbox,
            "balance": self.balance,
            "in_flight": {peer: [] for peer in self.outbox},
        }
        self.recording[sid] = set(self.outbox)
        self.send("marker", sid)

    def marker(self, sid, sender):
        if sid not in self.snapshots:
            self.start_snapshot(sid)
        if sid in self.recording:
            self.recording[sid].discard(sender)
            if not self.recording[sid]:
                self.snapshots[sid]["done"] = True
                del self.recording[sid]

    def transfer(self, target, amount):
        if target not in self.outbox or type(amount) is not int or amount <= 0:
            raise ValueError("invalid transfer")
        if amount > self.balance:
            raise ValueError("insufficient funds")
        self.balance -= amount
        self.send("money", amount, target)

    def receive(self, packet):
        if packet["id"] in self.received:
            return
        sender = packet["from"]
        if sender not in self.outbox:
            raise ValueError("unknown sender")
        kind, data = packet["kind"], packet["data"]
        if kind == "chat":
            self.pending.append(data)
            self.release_ready()
        elif kind == "write":
            self.merge(data["key"], data["version"])
        elif kind == "marker":
            self.marker(data, sender)
        elif kind == "money":
            self.balance += data
            for sid, channels in self.recording.items():
                if sender in channels:
                    self.snapshots[sid]["in_flight"][sender].append(data)
        else:
            raise ValueError("unknown packet")
        self.received.add(packet["id"])

    def route(self, method, path, body):
        if method == "GET" and path == "/health":
            return 200, {"ok": True}
        if method == "GET" and path == "/log":
            return 200, {"messages": self.log}
        if method == "GET" and path == "/balance":
            return 200, {"balance": self.balance}
        if method == "POST" and path == "/snapshot":
            sid = uuid4().hex
            self.start_snapshot(sid)
            return 200, {"id": sid}
        if method == "GET" and path.startswith("/snapshot/"):
            sid = path.split("/", 2)[2]
            if sid in self.snapshots:
                return 200, self.snapshots[sid]
            return 404, {"error": "unknown snapshot"}
        if method == "POST" and path == "/transfer":
            self.transfer(body["to"], body["amount"])
        elif path.startswith("/kv/") and method in ("GET", "PUT"):
            key = path[4:]
            if method == "GET":
                return 200, {"versions": self.store.get(key, [])}
            self.put(key, body["value"], body.get("context", {}))
        elif method == "POST" and path == "/say":
            self.say(body["text"])
        elif method == "POST" and path == "/peer":
            self.receive(body)
        else:
            return 404, {"error": "not found"}
        return 200, {"ok": True}


class Handler(BaseHTTPRequestHandler):
    def handle_request(self):
        node = self.server.node
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if size < 0:
                raise ValueError("negative content length")
            body = json.loads(self.rfile.read(size)) if size else {}
            if not isinstance(body, dict):
                raise ValueError("expected a JSON object")
            path = unquote(urlsplit(self.path).path)
            # No network I/O inside the critical section.
            with node.lock:
                status, result = node.route(self.command, path, body)
                data = json.dumps(result).encode()
        except (ValueError, KeyError, TypeError):
            status, data = 400, b'{"error":"invalid request"}'
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = do_POST = do_PUT = handle_request

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    peers = {addr.split(":")[0]: addr for addr in os.environ["PEERS"].split(",") if addr}
    server = ThreadingHTTPServer(("0.0.0.0", 8000), Handler)
    server.node = Node(os.environ["NODE_ID"], peers)
    for peer, address in peers.items():
        threading.Thread(target=deliver, args=(address, server.node.outbox[peer]),
                         daemon=True).start()
    server.serve_forever()
