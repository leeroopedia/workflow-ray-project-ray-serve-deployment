#!/usr/bin/env python3
"""
Deploy a Ray Serve application from configuration.

Executes the full deployment lifecycle: initializes Ray, builds the
deployment from a YAML config, and starts serving on the configured
HTTP endpoint.

Usage:
    python scripts/deploy.py --config config/default.yaml
    python scripts/deploy.py --config config/autoscaling_example.yaml
    python scripts/deploy.py --help
"""

import argparse
import logging
import signal
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.deployment.deployment_config import DeploymentConfig
from src.serving.serve_manager import ServeManager

logger = logging.getLogger(__name__)


def setup_logging(level: str, fmt: str) -> None:
    """Configure logging for the application."""
    logging.basicConfig(level=getattr(logging, level.upper()), format=fmt)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/default.yaml",
        help="Path to the deployment configuration YAML file (default: config/default.yaml)",
    )
    parser.add_argument(
        "--detach",
        action="store_true",
        help="Start the server and detach (don't block). Useful for testing.",
    )
    args = parser.parse_args()

    # Load configuration
    config = DeploymentConfig.from_yaml(args.config)
    setup_logging(config.log_level, config.log_format)

    logger.info("Starting Ray Serve Deployment workflow")
    logger.info("Configuration: %s", args.config)

    manager = ServeManager(config)

    # Handle graceful shutdown on SIGINT/SIGTERM
    def signal_handler(sig: int, frame: object) -> None:
        logger.info("Received signal %d, shutting down...", sig)
        manager.shutdown()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    try:
        # Step 1: Initialize Ray and Serve
        manager.start()

        # Steps 2-4: Build and deploy the application
        handle = manager.deploy()

        logger.info(
            "Deployment is live at http://%s:%d%s",
            config.http_host,
            config.http_port,
            config.route_prefix,
        )

        if args.detach:
            logger.info("Detached mode: server is running in the background")
            return

        # Block until interrupted
        logger.info("Press Ctrl+C to shut down")
        signal.pause()

    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received")
    finally:
        manager.shutdown()


if __name__ == "__main__":
    main()
