"""Real-time streaming analytics prototype (Case 4).
Producer -> SQS (Floci) -> batch consumer -> per-video stats + S3 archive.
Set USE_LOCAL_SIM=1 only with instructor approval: uses an in-memory SIMULATED queue/bucket."""
import os, time, json, uuid, random, threading, collections
import boto3
from flask import Flask, jsonify, request, send_from_directory

ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566")
USE_SIM = os.getenv("USE_LOCAL_SIM") == "1"
QUEUE, BUCKET, BATCH_SIZE = "viewer-events", "viewer-archive", 50
VIDEOS = ["V101", "V102", "V103", "V104", "V105"]
TITLES = {"V101": "Space Documentary", "V102": "Cooking Show", "V103": "Football Highlights",
          "V104": "Indie Film", "V105": "Tech Talk"}
CALLS, LOG = collections.Counter(), collections.deque(maxlen=25)   # evidence of AWS API calls
lock = threading.RLock()
IDLE = threading.Event(); IDLE.set()   # set while the consumer is not mid-poll/batch

class AwsBackend:
    mode = f"Floci via AWS SDK (boto3) at {ENDPOINT}"
    def __init__(self):
        kw = dict(endpoint_url=ENDPOINT, region_name="us-east-1",
                  aws_access_key_id="test", aws_secret_access_key="test")  # dummy credentials
        self.sqs, self.s3 = boto3.client("sqs", **kw), boto3.client("s3", **kw)
        for c in (self.sqs, self.s3):
            c.meta.events.register("before-call.*", self._log)
        self.url = self.sqs.create_queue(QueueName=QUEUE)["QueueUrl"]
        self.s3.create_bucket(Bucket=BUCKET)
    @staticmethod
    def _log(model, params, **kw):
        op = model.name; CALLS[op] += 1
        if op in ("SendMessageBatch", "DeleteMessageBatch", "PutObject", "PurgeQueue"):
            LOG.appendleft({"t": time.strftime("%H:%M:%S"), "service": model.service_model.service_name, "op": op})
    def send(self, bodies):
        for i in range(0, len(bodies), 10):
            self.sqs.send_message_batch(QueueUrl=self.url, Entries=[
                {"Id": str(j), "MessageBody": b} for j, b in enumerate(bodies[i:i + 10])])
    def receive(self):
        r = self.sqs.receive_message(QueueUrl=self.url, MaxNumberOfMessages=10, WaitTimeSeconds=1)
        return [(m["ReceiptHandle"], m["Body"]) for m in r.get("Messages", [])]
    def delete(self, handles):
        for i in range(0, len(handles), 10):
            self.sqs.delete_message_batch(QueueUrl=self.url, Entries=[
                {"Id": str(j), "ReceiptHandle": h} for j, h in enumerate(handles[i:i + 10])])
    def depth(self):
        a = self.sqs.get_queue_attributes(QueueUrl=self.url, AttributeNames=["All"])["Attributes"]
        return int(a.get("ApproximateNumberOfMessages", 0)) + int(a.get("ApproximateNumberOfMessagesNotVisible", 0))
    def archive(self, key, body):
        self.s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode())
    def purge(self):
        try: self.sqs.purge_queue(QueueUrl=self.url)
        except Exception: pass
        for o in self.s3.list_objects_v2(Bucket=BUCKET).get("Contents", []):
            self.s3.delete_object(Bucket=BUCKET, Key=o["Key"])

class SimBackend:   # SIMULATION: no AWS API is called
    mode = "LOCAL SIMULATION (in-memory queue + dict bucket, not AWS)"
    def __init__(self): self.q, self.store = collections.deque(), {}
    def send(self, bodies): self.q.extend(bodies)
    def receive(self):
        out = []
        for _ in range(min(10, len(self.q))): b = self.q.popleft(); out.append((b, b))
        time.sleep(0.2); return out
    def delete(self, handles): pass
    def depth(self): return len(self.q)
    def archive(self, key, body): self.store[key] = body
    def purge(self): self.q.clear(); self.store.clear()

B = SimBackend() if USE_SIM else AwsBackend()

def fresh():
    return {"paused": False, "sent": 0, "processed": 0, "dups": 0, "batches": 0, "archived": 0,
            "seen": set(), "last_test": None,
            "stats": {v: {"events": 0, "plays": 0, "watch_s": 0, "buffers": 0, "completes": 0} for v in VIDEOS},
            "expected": {v: 0 for v in VIDEOS}}
S = fresh()

def make_event():
    t = random.choices(["play", "buffer", "complete", "pause"], [50, 15, 20, 15])[0]
    return {"event_id": str(uuid.uuid4()), "video_id": random.choice(VIDEOS), "user_id": f"U{random.randint(1, 500)}",
            "type": t, "watch_s": random.randint(5, 300) if t in ("play", "complete") else 0, "ts": time.time()}

def produce(n):
    evs = [make_event() for _ in range(n)]
    B.send([json.dumps(e) for e in evs])          # ledger updated only after SQS accepted them
    with lock:
        S["sent"] += n
        for e in evs: S["expected"][e["video_id"]] += 1

def process(msgs):
    batch = []
    with lock:
        for _, body in msgs:
            e = json.loads(body)
            if e["event_id"] in S["seen"]: S["dups"] += 1; continue    # SQS is at-least-once -> dedupe
            S["seen"].add(e["event_id"]); batch.append(e)
            st = S["stats"][e["video_id"]]; st["events"] += 1
            if e["type"] == "play": st["plays"] += 1
            if e["type"] == "buffer": st["buffers"] += 1
            if e["type"] == "complete": st["completes"] += 1
            st["watch_s"] += e["watch_s"]
            S["processed"] += 1
        S["batches"] += 1; key = f"batches/batch-{S['batches']:06d}.json"
    B.archive(key, json.dumps(batch))                 # archive first, delete after (no loss on crash)
    B.delete([h for h, _ in msgs])
    with lock: S["archived"] += len(batch)

def consumer():
    while True:
        if S["paused"]: IDLE.set(); time.sleep(0.2); continue
        IDLE.clear(); msgs = []
        try:
            while len(msgs) < BATCH_SIZE and not S["paused"]:
                got = B.receive()
                if not got: break
                msgs += got
            if msgs: process(msgs)
            else: time.sleep(0.3)
        except Exception as ex: print("consumer error:", ex); time.sleep(1)

def reset():
    global S
    B.purge()
    with lock: S = fresh()

def selftest(n=500):
    """Required test: pause consumer -> burst -> resume -> verify backlog recovery and counts."""
    reset(); S["paused"] = True; IDLE.wait(5); B.purge(); rows = []
    add = lambda name, exp, act, ok: rows.append({"test": name, "expected": exp, "actual": act, "pass": bool(ok)})
    produce(n); time.sleep(2)
    add("Consumer paused: nothing processed", 0, S["processed"], S["processed"] == 0)
    add("Backlog builds during pause", n, S["sent"] - S["processed"], S["sent"] - S["processed"] == n)
    qd = B.depth(); add("Queue depth reported by SQS", n, qd, qd == n)
    t0 = time.time(); S["paused"] = False
    while S["processed"] < n and time.time() - t0 < 60: time.sleep(0.2)
    rec = round(time.time() - t0, 2)
    add("Backlog recovered after resume", 0, S["sent"] - S["processed"], S["processed"] == n)
    add("Total processed equals sent", n, S["processed"], S["processed"] == n)
    per = {v: S["stats"][v]["events"] for v in VIDEOS}
    add("Per-video counts match what was sent", S["expected"], per, per == S["expected"])
    add("Events archived", n, S["archived"], S["archived"] == n)
    add("Duplicate events ignored", 0, S["dups"], S["dups"] == 0)
    res = {"mode": B.mode, "events": n, "recovery_seconds": rec, "rows": rows, "all_passed": all(r["pass"] for r in rows)}
    S["last_test"] = res
    json.dump(res, open("test_results.json", "w"), indent=2)
    return res

app = Flask(__name__, static_folder="static")
@app.get("/")
def index(): return send_from_directory("static", "index.html")

@app.get("/api/status")
def status():
    with lock:
        s = {k: v for k, v in S.items() if k != "seen"}
    try: qd = B.depth()
    except Exception: qd = None
    s.update(mode=B.mode, backlog=S["sent"] - S["processed"], queue_depth=qd,
             titles=TITLES, aws_calls=dict(CALLS), log=list(LOG))
    return jsonify(s)

@app.post("/api/events")
def events(): produce(min(int((request.json or {}).get("count", 10)), 5000)); return jsonify(ok=True)

@app.post("/api/consumer")
def consumer_ctl(): S["paused"] = (request.json or {}).get("action") == "pause"; return jsonify(paused=S["paused"])

@app.post("/api/reset")
def reset_ep(): reset(); return jsonify(ok=True)

@app.post("/api/selftest")
def selftest_ep(): return jsonify(selftest())

if __name__ == "__main__":
    threading.Thread(target=consumer, daemon=True).start()
    print("Backend mode:", B.mode); app.run(port=5000, threaded=True)
