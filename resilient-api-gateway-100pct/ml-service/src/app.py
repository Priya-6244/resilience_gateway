
import random,time
from fastapi import FastAPI, HTTPException
app = FastAPI()

@app.get("/health")
def h(): return {"ok":True}

@app.post("/predict")
def p(d:dict):
    time.sleep(random.uniform(0.1,0.5))
    if random.random()<0.2:
        raise HTTPException(500,"fail")
    return {"prediction":[0.5,0.2]}
