"""Persistent local settings: a single API instance writes atomically."""
import json
import os
import tempfile
import time
from pathlib import Path
from threading import Lock
from .config import CONTROL_DIR, DEFAULT_TEMPERATURE_THRESHOLD
from .locations import DEVICE_LOCATION

PATH = Path(CONTROL_DIR) / "settings.json"
LOCK = Lock()

def read_control():
    defaults = {"producer_paused": False, "temperature_threshold": DEFAULT_TEMPERATURE_THRESHOLD, "sensors": {}}
    try:
        return defaults | json.loads(PATH.read_text())
    except FileNotFoundError:
        return defaults

def _save(settings):
    PATH.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=PATH.parent)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(settings, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(name, PATH)
    finally:
        if os.path.exists(name):
            os.unlink(name)
    return settings

def update_control(**changes):
    with LOCK:
        return _save(read_control() | changes)

def update_sensor(device, enabled=None, fault=None):
    if device not in DEVICE_LOCATION:
        raise KeyError(device)
    with LOCK:
        settings = read_control()
        old = settings["sensors"].get(device, {"enabled": True, "fault": False, "changed_at": 0})
        new = dict(old)
        if enabled is not None:
            new["enabled"] = enabled
        if fault is not None:
            new["fault"] = fault
        if new != old:
            new["changed_at"] = time.time()
        settings["sensors"][device] = new
        _save(settings)
        return {"device_id": device, **new}
