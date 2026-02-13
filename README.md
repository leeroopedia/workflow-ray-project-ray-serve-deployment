# Ray Serve Deployment Workflow

> Deploy, scale, and serve ML models or business logic as HTTP endpoints using Ray Serve's production-grade serving framework.

## Overview

### What is this?

This project implements a complete workflow for deploying applications with [Ray Serve](https://docs.ray.io/en/latest/serve/index.html), an open-source framework for building online inference APIs. It takes you from defining a model class all the way through deploying it behind an HTTP endpoint with autoscaling, health checks, and replica management — all driven by a YAML configuration file.

### Why use this?

Deploying ML models in production typically requires stitching together a web server, load balancer, health monitoring, and scaling logic. Ray Serve handles all of this on top of Ray's distributed actor system. This workflow provides a structured, config-driven way to go from "I have a model" to "I have a scalable serving endpoint" without writing boilerplate infrastructure code.

### When to use this?

Use this workflow when you need to:

- Serve a trained ML model behind an HTTP API with production features
- Scale inference replicas up and down based on request load
- Deploy multiple models behind different routes on the same cluster
- Replace a Flask/FastAPI serving setup with something that scales horizontally

**Example use cases:**
- Real-time prediction API for an NLP classifier
- Multi-model composition pipeline (e.g., feature extraction → scoring → ranking)
- Online serving of recommendation models with GPU inference
- A/B testing different model versions via route-based deployment

---

## Quick Start

### Prerequisites

- Python 3.10+
- A machine or cluster where Ray can start (single node is fine for development)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-ray-project-ray-serve-deployment.git
cd workflow-ray-project-ray-serve-deployment
pip install -r requirements.txt
```

### Basic Usage

```bash
# Deploy with default configuration (1 replica, CPU, port 8000)
python scripts/deploy.py --config config/default.yaml

# In another terminal, send a test request
python scripts/send_request.py --url http://localhost:8000/ --input "hello"

# Check deployment status
python scripts/status.py
```

Or run the self-contained example:

```bash
python examples/basic_deployment.py
```

---

## Project Structure

```
workflow-ray-project-ray-serve-deployment/
├── README.md
├── requirements.txt
├── Dockerfile
├── .gitignore
├── config/
│   ├── default.yaml                 # Default deployment configuration
│   └── autoscaling_example.yaml     # Autoscaling configuration example
├── src/
│   ├── __init__.py
│   ├── deployment/                  # Deployment definition and config
│   │   ├── __init__.py
│   │   ├── deployment_config.py     # YAML config loading and validation
│   │   └── model_deployment.py      # Base model deployment class
│   ├── serving/                     # Serve control plane and lifecycle
│   │   ├── __init__.py
│   │   ├── serve_manager.py         # 7-step workflow orchestrator
│   │   └── application_builder.py   # Deployment builder (config → Application)
│   └── monitoring/                  # Metrics and status reporting
│       ├── __init__.py
│       └── metrics_collector.py     # Serve status collection
├── scripts/
│   ├── deploy.py                    # Main entry point: deploy from config
│   ├── send_request.py              # Send HTTP requests to a deployment
│   └── status.py                    # Check deployment status
├── examples/
│   ├── basic_deployment.py          # Minimal deployment example
│   ├── autoscaling_deployment.py    # Autoscaling example
│   └── config_driven_deployment.py  # Config-driven deployment example
└── tests/
    ├── __init__.py
    ├── test_deployment_config.py    # Config loading and validation tests
    └── test_model_deployment.py     # Model deployment unit tests
```

**Why this structure?**

This follows the Inference/Serving project convention where code is organized by responsibility:

- **`config/`** — YAML-driven configuration keeps deployment parameters separate from code, making it easy to adjust replica counts, resources, or autoscaling without changing Python files.
- **`src/deployment/`** — Defines *what* gets deployed (the model class and its configuration).
- **`src/serving/`** — Manages *how* it gets deployed (the Serve lifecycle and application building).
- **`src/monitoring/`** — Handles *observing* the deployment (status checks, metrics).
- **`scripts/`** — CLI entry points for operators who deploy, query, and test.
- **`examples/`** — Self-contained runnable examples for learning the patterns.

---

## Configuration

All deployment parameters are controlled via YAML configuration files in `config/`.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `deployment.name` | Deployment identifier in the Serve control plane | `my_model` |
| `deployment.num_replicas` | Number of replica actors to run | `1` |
| `deployment.max_ongoing_requests` | Max concurrent requests per replica | `100` |
| `resources.num_cpus` | CPUs allocated per replica | `1.0` |
| `resources.num_gpus` | GPUs allocated per replica | `0.0` |
| `autoscaling.enabled` | Enable dynamic replica scaling | `false` |
| `autoscaling.min_replicas` | Minimum replica count | `1` |
| `autoscaling.max_replicas` | Maximum replica count | `10` |
| `autoscaling.target_ongoing_requests` | Queue depth target per replica | `1` |
| `autoscaling.downscale_delay_s` | Cooldown before scaling down | `600.0` |
| `autoscaling.upscale_delay_s` | Cooldown before scaling up | `30.0` |
| `http.host` | HTTP server bind address | `0.0.0.0` |
| `http.port` | HTTP server port | `8000` |

### Example: Autoscaling GPU Deployment

```yaml
deployment:
  name: "nlp_classifier"
  num_replicas: 2
  max_ongoing_requests: 50

resources:
  num_cpus: 2.0
  num_gpus: 1.0

autoscaling:
  enabled: true
  min_replicas: 2
  max_replicas: 20
  target_ongoing_requests: 5
  upscale_delay_s: 15.0
```

---

## Detailed Usage

### Step-by-Step Guide

The workflow follows 7 steps that map directly to Ray Serve's deployment lifecycle:

**Step 1 — Initialize Serve control plane:**
Ray is started and the Serve controller (a detached actor managing all deployment state) is initialized along with HTTP proxy actors.

**Step 2 — Define deployment class:**
Write a Python class with a `__call__` method (for HTTP) or any named method (for handle-based calls). The class is instantiated as a Ray actor for each replica.

**Step 3 — Configure and bind:**
Set replica count, resources, autoscaling policy, and constructor arguments. Calling `.bind()` produces a deployable Application object.

**Step 4 — Deploy application:**
`serve.run()` submits the application to the controller, which creates replica actors, waits for them to become healthy, and returns a `DeploymentHandle`.

**Step 5 — Send requests:**
Use the `DeploymentHandle` programmatically or send HTTP requests to the configured endpoint. The router load-balances across healthy replicas.

**Step 6 — Monitor and scale:**
The controller continuously monitors replica health and adjusts counts based on autoscaling policy. Use `scripts/status.py` to check status.

**Step 7 — Shutdown:**
`serve.shutdown()` terminates all replicas, the controller, and proxy actors.

### Advanced Options

```bash
# Deploy and detach (don't block the terminal)
python scripts/deploy.py --config config/default.yaml --detach

# Send a JSON payload
python scripts/send_request.py --json '{"input": [1, 2, 3]}'

# Batch inference from a JSONL file
python scripts/send_request.py --batch inputs.jsonl

# Load test with repeated requests
python scripts/send_request.py --count 100

# Get status as JSON
python scripts/status.py --json-output

# Connect to a remote Ray cluster
python scripts/status.py --address ray://remote-host:10001
```

### Custom Deployment Class

To deploy your own model, subclass `ModelDeployment` or write a class from scratch:

```python
from ray import serve

@serve.deployment(num_replicas=2)
class MyCustomModel:
    def __init__(self, model_path: str):
        import torch
        self.model = torch.load(model_path)

    async def __call__(self, request):
        data = await request.json()
        prediction = self.model(data["input"])
        return {"prediction": prediction.tolist()}

app = MyCustomModel.bind(model_path="models/my_model.pt")
handle = serve.run(app)
```

### Docker Deployment

```bash
docker build -t ray-serve-deployment .
docker run -p 8000:8000 ray-serve-deployment
```

---

## Development

### Running Tests

```bash
pytest tests/ -v
```

### Code Style

This project uses standard Python conventions with type hints on all function signatures. Format with `black` and lint with `ruff` if desired:

```bash
pip install black ruff
black src/ scripts/ tests/
ruff check src/ scripts/ tests/
```

---

## References

- [Ray Serve documentation](https://docs.ray.io/en/latest/serve/index.html)
- [Ray project on GitHub](https://github.com/ray-project/ray)
- [Ray Serve Java API source](https://github.com/ray-project/ray/tree/master/java/serve/src/main/java/io/ray/serve) — the Java implementation this workflow is derived from
- [Ray Serve deployment guide](https://docs.ray.io/en/latest/serve/deploy-many-models/multi-app.html)

---

## License

Apache License 2.0 — consistent with the [Ray project](https://github.com/ray-project/ray/blob/master/LICENSE).
