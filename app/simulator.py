"""Генерация показаний датчиков в локациях (зонах)."""
import random
from datetime import datetime, timezone
from .locations import LOCATIONS, INITIAL_BATTERIES

class Simulator:
    def __init__(self, rng=None):
        self.rng = rng or random.Random()
        self.index = 0
        self.batteries = dict(INITIAL_BATTERIES)
        self.locations = list(LOCATIONS)

    def generate(self, settings, now=None):
        loc = self.locations[self.index]
        self.index = (self.index+1) % len(self.locations)
        zone = LOCATIONS[loc]
        now = now or datetime.now(timezone.utc)
        temp = zone["temperature"] + self.rng.uniform(-0.7,0.7)
        humidity = zone["humidity"] + self.rng.uniform(-2,2)
        if self.rng.random() < 0.04:
            temp += self.rng.uniform(8,12)
        if self.rng.random() < 0.03:
            humidity = self.rng.uniform(90,97)
        paused = settings.get("producer_paused", False)
        readings = []
        states = []
        for device in zone["devices"]:
            cfg = settings.get("sensors",{}).get(device,{})
            enabled = cfg.get("enabled",True)
            fault = cfg.get("fault",False)
            states.append({"device_id":device,"enabled":enabled,"fault":fault})
            if not enabled or paused:
                continue
            self.batteries[device] = max(2.9,self.batteries[device]-self.rng.uniform(0.00005,0.0002))
            readings.append({"device_id":device,
                             "temperature":round(temp+self.rng.uniform(-.25,.25)+(5 if fault else 0),2),
                             "humidity":round(min(100,max(0,humidity+self.rng.uniform(-1,1)+(15 if fault else 0))),2),
                             "voltage":round(min(4.2,max(2.8,self.batteries[device]+self.rng.gauss(0,.01))),3)})
        return {"location_id":loc,"timestamp":now.isoformat(timespec="milliseconds"),
                "temperature_threshold":settings["temperature_threshold"],"paused":paused,
                "sensors":states,"readings":readings}
