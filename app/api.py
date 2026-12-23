"""FastAPI"""
import httpx
from fastapi import FastAPI,HTTPException
from fastapi.responses import RedirectResponse,JSONResponse
from pydantic import BaseModel,Field
from .control import read_control,update_control,update_sensor
from .locations import LOCATIONS,DEVICE_LOCATION
from .vm import VictoriaMetrics

app=FastAPI(title="PulseStream controls",version="5.0.0")

@app.exception_handler(httpx.HTTPError)
async def unavailable(_request,_exc):
    return JSONResponse(status_code=503,content={"detail":"VictoriaMetrics unavailable"})

@app.get("/",include_in_schema=False)
def root():
    return RedirectResponse("/docs")

@app.get("/api/health")
def health():
    db=VictoriaMetrics()
    try:
        db.query("vector(1)")
        return {"status":"ok","victoriametrics":"ok"}
    finally:
        db.close()

@app.get("/api/catalog")
def catalog():
    return LOCATIONS

class SensorControl(BaseModel):
    enabled:bool|None=None
    fault:bool|None=None

class ProducerControl(BaseModel):
    paused:bool

class ThresholdControl(BaseModel):
    temperature_threshold:float=Field(ge=-50,le=150)

@app.get("/api/control")
def settings():
    return read_control()

@app.post("/api/control/sensors/{device_id}")
def sensor(device_id:str,payload:SensorControl):
    if device_id not in DEVICE_LOCATION:
        raise HTTPException(404,"Unknown sensor")
    if payload.enabled is None and payload.fault is None:
        raise HTTPException(400,"Supply enabled or fault")
    return update_sensor(device_id,enabled=payload.enabled,fault=payload.fault)

@app.post("/api/control/producer")
def producer(payload:ProducerControl):
    return update_control(producer_paused=payload.paused)

@app.post("/api/control/threshold")
def threshold(payload:ThresholdControl):
    return update_control(temperature_threshold=payload.temperature_threshold)
