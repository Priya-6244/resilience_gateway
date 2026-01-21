
import os, time, json
from fastapi import FastAPI, Request, HTTPException
import redis, httpx

r = redis.Redis(
    host=os.getenv("REDIS_HOST"),
    port=int(os.getenv("REDIS_PORT")),
    decode_responses=True
)

CAPACITY = int(os.getenv("RATE_LIMIT_CAPACITY"))
REFILL = int(os.getenv("RATE_LIMIT_REFILL_SECONDS"))
FAIL_THRESHOLD = int(os.getenv("CIRCUIT_FAILURE_THRESHOLD"))
RESET_TIMEOUT = int(os.getenv("CIRCUIT_RESET_TIMEOUT"))
HALF_OPEN_LIMIT = int(os.getenv("HALF_OPEN_TEST_REQUESTS"))
STREAM = os.getenv("REDIS_STREAM_KEY")

app = FastAPI(title="Resilient API Gateway", version="1.0")

def publish(evt):
    r.xadd(STREAM, evt)

def token_bucket(ip):
    key = f"bucket:{ip}"
    now = time.time()
    data = r.hgetall(key)
    tokens = float(data.get("tokens", CAPACITY))
    last = float(data.get("last", now))
    tokens = min(CAPACITY, tokens + (now-last)*(CAPACITY/REFILL))
    if tokens < 1:
        publish({"eventType":"RATE_LIMITED","clientIp":ip,"timestamp":now})
        return -1, 0
    tokens -= 1
    r.hset(key, mapping={"tokens":tokens,"last":now})
    r.expire(key, REFILL)
    return 0, int(tokens)

def cb_state():
    return r.get("cb:state") or "CLOSED"

def set_state(new):
    old = cb_state()
    r.set("cb:state", new)
    r.set("cb:time", time.time())
    r.set("cb:test", 0)
    publish({"eventType":"CIRCUIT_STATE","oldState":old,"newState":new,"timestamp":time.time()})

@app.get("/health")
def health():
    return {"status":"ok"}

@app.post("/api/v1/inference")
async def inference(req: Request):
    ip = req.client.host
    rl, remaining = token_bucket(ip)
    if rl < 0:
        raise HTTPException(429, "Too Many Requests", headers={"X-RateLimit-Remaining":str(remaining)})

    state = cb_state()
    if state == "OPEN":
        if time.time() - float(r.get("cb:time")) > RESET_TIMEOUT:
            set_state("HALF_OPEN")
        else:
            raise HTTPException(503, "Circuit Open")

    if state == "HALF_OPEN":
        used = int(r.get("cb:test") or 0)
        if used >= HALF_OPEN_LIMIT:
            raise HTTPException(503, "Circuit Half-Open")
        r.incr("cb:test")

    try:
        async with httpx.AsyncClient(timeout=2) as c:
            resp = await c.post("http://ml-service:8001/predict", json=await req.json())
        if resp.status_code >= 500:
            raise Exception("downstream")
        r.set("cb:fails", 0)
        if state == "HALF_OPEN":
            set_state("CLOSED")
        return resp.json()
    except Exception:
        fails = int(r.get("cb:fails") or 0) + 1
        r.set("cb:fails", fails)
        if fails >= FAIL_THRESHOLD:
            set_state("OPEN")
        raise HTTPException(500, "Inference failed")
