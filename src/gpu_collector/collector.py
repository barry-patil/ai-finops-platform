"""
Collects GPU utilization from DCGM exporter and AI API costs from CloudWatch,
publishes both to Kafka for real-time processing.
Runs as a DaemonSet on GPU nodes.
"""

import asyncio
import json
import logging
import os
import time
from datetime import datetime, timezone

import boto3
import httpx
from kafka import KafkaProducer

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
DCGM_ENDPOINT   = os.environ.get("DCGM_ENDPOINT", "http://localhost:9400/metrics")
NODE_NAME       = os.environ.get("NODE_NAME", "unknown")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=3,
)

cloudwatch = boto3.client("cloudwatch", region_name=os.environ.get("AWS_REGION", "ap-south-1"))


def parse_dcgm_metrics(raw: str) -> list[dict]:
    """Parse Prometheus text format from DCGM exporter."""
    metrics = []
    for line in raw.splitlines():
        if line.startswith("#") or not line.strip():
            continue
        if "DCGM_FI_DEV_GPU_UTIL" in line:
            parts = line.split()
            if len(parts) < 2:
                continue
            labels_str = parts[0]
            value = float(parts[1])
            gpu_id = "unknown"
            if "gpu=" in labels_str:
                gpu_id = labels_str.split('gpu="')[1].split('"')[0]
            metrics.append({
                "type": "gpu_utilization",
                "gpu_id": gpu_id,
                "node": NODE_NAME,
                "utilization_pct": value,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            })
    return metrics


async def collect_gpu_metrics():
    async with httpx.AsyncClient() as client:
        while True:
            try:
                resp = await client.get(DCGM_ENDPOINT, timeout=5)
                metrics = parse_dcgm_metrics(resp.text)
                for m in metrics:
                    producer.send("gpu-metrics", m)
                    if m["utilization_pct"] < 10:
                        producer.send("cost-anomalies", {
                            "type": "idle_gpu",
                            "node": NODE_NAME,
                            "gpu_id": m["gpu_id"],
                            "utilization_pct": m["utilization_pct"],
                            "timestamp": m["timestamp"],
                            "message": f"GPU {m['gpu_id']} on {NODE_NAME} has been idle (< 10% util)",
                        })
                producer.flush()
            except Exception as e:
                logger.error(f"GPU metrics collection failed: {e}")
            await asyncio.sleep(30)


async def collect_api_costs():
    """Pulls AI API spend from CloudWatch cost metrics every 5 minutes."""
    ce = boto3.client("ce", region_name="us-east-1")
    while True:
        try:
            from datetime import timedelta
            end   = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            start = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
            resp = ce.get_cost_and_usage(
                TimePeriod={"Start": start, "End": end},
                Granularity="DAILY",
                Metrics=["UnblendedCost"],
                Filter={
                    "Dimensions": {
                        "Key": "SERVICE",
                        "Values": ["Amazon SageMaker", "Amazon Bedrock"],
                    }
                },
                GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}],
            )
            for result in resp["ResultsByTime"]:
                for group in result.get("Groups", []):
                    service = group["Keys"][0]
                    cost    = float(group["Metrics"]["UnblendedCost"]["Amount"])
                    event   = {
                        "type": "api_cost",
                        "service": service,
                        "cost_usd": cost,
                        "date": result["TimePeriod"]["Start"],
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                    }
                    producer.send("api-costs", event)
                    if cost > float(os.environ.get("DAILY_COST_THRESHOLD", "50")):
                        producer.send("cost-anomalies", {
                            **event,
                            "type": "cost_threshold_exceeded",
                            "threshold": float(os.environ.get("DAILY_COST_THRESHOLD", "50")),
                            "message": f"{service} spend ${cost:.2f} exceeded daily threshold",
                        })
            producer.flush()
        except Exception as e:
            logger.error(f"API cost collection failed: {e}")
        await asyncio.sleep(300)


async def main():
    await asyncio.gather(collect_gpu_metrics(), collect_api_costs())


if __name__ == "__main__":
    asyncio.run(main())
