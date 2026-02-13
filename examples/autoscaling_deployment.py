#!/usr/bin/env python3
"""
Autoscaling Ray Serve deployment example.

Demonstrates how to configure autoscaling for a deployment that
dynamically adjusts replica counts based on request load.

Usage:
    python examples/autoscaling_deployment.py
"""

import time

import ray
from ray import serve


@serve.deployment(
    num_replicas=1,
    autoscaling_config={
        "min_replicas": 1,
        "max_replicas": 5,
        "target_ongoing_requests": 2,
        "upscale_delay_s": 10,
        "downscale_delay_s": 30,
    },
)
class CPUIntensiveModel:
    """A deployment that simulates CPU-intensive inference.

    Autoscaling will add replicas when the target ongoing requests
    threshold is exceeded.
    """

    def __init__(self) -> None:
        self.model_name = "cpu_intensive_v1"

    async def __call__(self, request) -> dict:
        # Simulate computation time
        import asyncio

        await asyncio.sleep(0.5)

        input_data = request if isinstance(request, str) else str(request)
        return {
            "model": self.model_name,
            "input": input_data,
            "result": f"processed_{input_data}",
        }


def main() -> None:
    ray.init()

    app = CPUIntensiveModel.bind()
    handle = serve.run(app, name="autoscaling_demo", route_prefix="/predict")

    print("Autoscaling deployment is live at http://localhost:8000/predict")
    print("Sending concurrent requests to trigger autoscaling...\n")

    # Send a burst of concurrent requests to trigger upscaling
    import concurrent.futures

    responses = []
    for i in range(10):
        responses.append(handle.remote(f"input_{i}"))

    # Collect results
    for i, resp in enumerate(responses):
        result = resp.result()
        print(f"  Request {i}: {result['result']}")

    # Check status to see if replicas scaled up
    print("\nChecking deployment status...")
    status = serve.status()
    for app_name, app_status in status.applications.items():
        print(f"Application '{app_name}': {app_status.status.name}")

    serve.shutdown()
    ray.shutdown()
    print("\nDone!")


if __name__ == "__main__":
    main()
