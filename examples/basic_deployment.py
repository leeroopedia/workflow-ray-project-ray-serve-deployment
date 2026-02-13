#!/usr/bin/env python3
"""
Basic Ray Serve deployment example.

Demonstrates the minimal steps to deploy a model with Ray Serve:
1. Define a deployment class
2. Decorate and bind it
3. Deploy with serve.run()
4. Send requests
5. Shut down

Usage:
    python examples/basic_deployment.py
"""

import ray
from ray import serve


# Step 2: Define a deployment class
@serve.deployment(num_replicas=1)
class Greeter:
    """Simple deployment that returns a greeting."""

    def __init__(self, greeting: str = "Hello"):
        self.greeting = greeting
        self.request_count = 0

    async def __call__(self, request) -> dict:
        self.request_count += 1
        name = "world"
        if isinstance(request, dict):
            name = request.get("name", "world")
        return {
            "message": f"{self.greeting}, {name}!",
            "request_number": self.request_count,
        }


def main() -> None:
    # Step 1: Initialize Ray
    ray.init()

    # Step 3: Bind constructor arguments and deploy
    app = Greeter.bind(greeting="Hi there")

    # Step 4: Deploy the application
    handle = serve.run(app, name="greeter_app", route_prefix="/greet")

    print("Deployment is live at http://localhost:8000/greet")

    # Step 5: Send requests via handle
    result = handle.remote({"name": "Ray Serve"}).result()
    print(f"Response: {result}")

    # Send a few more requests
    for name in ["Alice", "Bob", "Charlie"]:
        result = handle.remote({"name": name}).result()
        print(f"  {name} -> {result['message']}")

    # Step 6: Check status
    status = serve.status()
    for app_name, app_status in status.applications.items():
        print(f"\nApplication '{app_name}': {app_status.status.name}")

    # Step 7: Shutdown
    serve.shutdown()
    ray.shutdown()
    print("\nDone!")


if __name__ == "__main__":
    main()
