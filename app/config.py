import os
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9094")
KAFKA_RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "telemetry.snapshots.v1")
VM_URL = os.getenv("VM_URL", "http://victoriametrics:8428").rstrip("/")
CONTROL_DIR = os.getenv("CONTROL_DIR", "./control")
DEFAULT_TEMPERATURE_THRESHOLD = float(os.getenv("DEFAULT_TEMPERATURE_THRESHOLD", "28"))
LOCATION_INTERVAL_SECONDS = max(0.005, float(os.getenv("LOCATION_INTERVAL_SECONDS","0.10")))
