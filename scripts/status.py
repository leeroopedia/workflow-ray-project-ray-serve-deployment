#!/usr/bin/env python3
"""
Check the status of running Ray Serve deployments.

Connects to a running Ray cluster and queries the Serve control plane
for deployment health, replica counts, and application status.

Usage:
    python scripts/status.py
    python scripts/status.py --address ray://localhost:10001
    python scripts/status.py --help
"""

import argparse
import json
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import ray
from ray import serve

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--address",
        type=str,
        default="auto",
        help="Ray cluster address (default: 'auto' for local cluster)",
    )
    parser.add_argument(
        "--json-output",
        action="store_true",
        help="Output status as JSON instead of human-readable format",
    )
    args = parser.parse_args()

    # Connect to Ray cluster
    if not ray.is_initialized():
        try:
            ray.init(address=args.address, namespace="serve")
        except Exception as e:
            logger.error("Failed to connect to Ray cluster: %s", e)
            sys.exit(1)

    try:
        status = serve.status()
    except Exception as e:
        logger.error("Failed to get Serve status: %s", e)
        sys.exit(1)

    if args.json_output:
        output = {}
        for app_name, app_status in status.applications.items():
            deps = {}
            for dep_name, dep_status in app_status.deployments.items():
                deps[dep_name] = {
                    "status": dep_status.status.name,
                    "message": dep_status.message or "",
                }
            output[app_name] = {
                "status": app_status.status.name,
                "deployments": deps,
            }
        print(json.dumps(output, indent=2))
    else:
        print("\n=== Ray Serve Status ===\n")
        if not status.applications:
            print("No applications deployed.")
        for app_name, app_status in status.applications.items():
            print(f"Application: {app_name}")
            print(f"  Status: {app_status.status.name}")
            for dep_name, dep_status in app_status.deployments.items():
                msg = f" ({dep_status.message})" if dep_status.message else ""
                print(f"  Deployment: {dep_name} - {dep_status.status.name}{msg}")
            print()

    ray.shutdown()


if __name__ == "__main__":
    main()
