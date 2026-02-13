#!/usr/bin/env python3
"""
Configuration-driven Ray Serve deployment example.

Demonstrates how to use the workflow's YAML configuration system to
deploy a model without writing deployment code.

Usage:
    python examples/config_driven_deployment.py
    python examples/config_driven_deployment.py --config config/autoscaling_example.yaml
"""

import argparse
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.deployment.deployment_config import DeploymentConfig
from src.serving.serve_manager import ServeManager


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--config",
        type=str,
        default="config/default.yaml",
        help="Path to deployment config YAML",
    )
    args = parser.parse_args()

    # Load config and create manager
    config = DeploymentConfig.from_yaml(args.config)
    manager = ServeManager(config)

    # Run the full workflow with sample requests
    sample_requests = [
        {"input": "sample_1"},
        {"input": "sample_2"},
        {"input": "sample_3"},
    ]

    print(f"Running deployment workflow with config: {args.config}\n")

    results = manager.run_workflow(requests=sample_requests)

    print("\nResults:")
    for i, result in enumerate(results):
        print(f"  Request {i + 1}: {result}")


if __name__ == "__main__":
    main()
