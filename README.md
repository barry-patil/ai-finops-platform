# AI FinOps Platform

GPU compute is expensive and easy to waste. Training jobs finish and leave instances running. API calls to Bedrock or SageMaker endpoints accumulate quietly. By the time the bill arrives, nobody knows which team or workload was responsible.

This platform gives real-time visibility into both: GPU utilization from DCGM exporter and AI API spend from AWS Cost Explorer, both streamed through Kafka into Grafana. When a GPU sits idle or spend crosses a daily threshold, an anomaly event fires and routes to Slack.

I built this because we were running GPU instances for ML training jobs and couldn't tell which ones were actually being used vs. left running overnight. A month after deploying this, we cut the GPU-related portion of the cloud bill significantly just by having visibility.

## Architecture

```
GPU nodes (DaemonSet)
  └── DCGM Exporter → collector.py ──┐
                                      ├──► Kafka (Strimzi, 3 brokers)
AWS Cost Explorer                     │        ├── gpu-metrics topic
  └── collector.py ────────────────── ┘        ├── api-costs topic
                                               └── cost-anomalies topic
                                                        │
                                               Kafka Connect → Prometheus
                                                        │
                                                     Grafana dashboards
                                                        │
                                               cost-anomalies → Slack alert
```

## Key components

**DCGM Exporter** runs as a DaemonSet on GPU nodes and exposes per-GPU utilization, memory usage, and temperature as Prometheus metrics. The collector reads these every 30 seconds and publishes to Kafka.

**Strimzi** manages the Kafka cluster on Kubernetes. Three brokers, three topics, replication factor 3. The `cost-anomalies` topic has 30-day retention so you can look back at when anomalies occurred.

**OpenCost** provides Kubernetes-native cost allocation — it maps GPU node costs to namespaces and workloads, so you can see not just that a GPU is idle but which team's workload left it running.

**Grafana** has two dashboards: one for real-time GPU utilization across the cluster, one for API spend trends with daily/weekly breakdowns.

## Deploying

```bash
# 1. Provision EKS
cd terraform && terraform init && terraform apply

# 2. Install Strimzi operator
kubectl apply -f https://strimzi.io/install/latest?namespace=finops -n finops

# 3. Deploy Kafka cluster and topics
kubectl apply -f k8s/kafka/

# 4. Deploy GPU metric collector (as DaemonSet on GPU nodes)
kubectl apply -f k8s/gpu-collector/

# 5. Deploy OpenCost
helm install opencost opencost/opencost -n opencost --create-namespace

# 6. Deploy Grafana with pre-built dashboards
kubectl apply -f k8s/grafana/
```

## Alert thresholds

Set via environment variables on the collector DaemonSet:

| Variable | Default | Meaning |
|----------|---------|---------|
| `DAILY_COST_THRESHOLD` | `50` | USD per day per service before anomaly fires |
| GPU idle threshold | `10%` | Utilization below this triggers idle alert |

The idle threshold is intentionally low. A GPU at 15% for 6 hours is probably a training job that finished and the instance wasn't terminated — that's the pattern this catches.
