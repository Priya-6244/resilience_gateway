
import redis,os,json
r=redis.Redis(host=os.getenv("REDIS_HOST"),port=int(os.getenv("REDIS_PORT")),decode_responses=True)
last="0-0"
while True:
    for _,msgs in r.xread({os.getenv("REDIS_STREAM_KEY"):last},block=0):
        for i,d in msgs:
            print("EVENT",json.dumps(d))
            last=i
