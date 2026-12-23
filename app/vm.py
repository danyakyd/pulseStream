"""HTTP-клиент, используемый Spark Driver для Вики."""
import time
import httpx
from .config import VM_URL

class VictoriaMetrics:
    def __init__(self,client=None):
        self.client=client or httpx.Client(base_url=VM_URL,timeout=20,trust_env=False)
    def close(self):
        self.client.close()
    def write_text(self,body):
        if body:
            r=self.client.post("/api/v1/import/prometheus",content=body,
                               headers={"Content-Type":"text/plain"})
            r.raise_for_status()
    def query(self,expression,now=None):
        r=self.client.get("/api/v1/query",params={"query":expression,"time":time.time() if now is None else now,"nocache":"1"})
        r.raise_for_status()
        result=r.json()
        if result.get("status")!="success":
            raise ValueError(f"VM query failed: {result}")
        return result["data"]["result"]
