#!/usr/bin/env python3
"""
Send requests to a running Ray Serve deployment.

Sends HTTP requests to a deployed Ray Serve application for testing
or batch inference. Supports single and batch request modes.

Usage:
    python scripts/send_request.py --url http://localhost:8000/ --input "hello world"
    python scripts/send_request.py --url http://localhost:8000/ --json '{"input": "data"}'
    python scripts/send_request.py --url http://localhost:8000/ --batch inputs.jsonl
    python scripts/send_request.py --help
"""

import argparse
import json
import logging
import sys
import time
from pathlib import Path

import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def send_single_request(url: str, payload: dict) -> dict:
    """Send a single prediction request.

    Args:
        url: The deployment HTTP endpoint URL.
        payload: JSON-serializable request payload.

    Returns:
        Response JSON as a dictionary.
    """
    start = time.monotonic()
    resp = requests.post(url, json=payload, timeout=60)
    latency_ms = (time.monotonic() - start) * 1000

    resp.raise_for_status()
    result = resp.json()
    logger.info("Response (%.1fms): %s", latency_ms, result)
    return result


def send_batch_requests(url: str, payloads: list) -> list:
    """Send a batch of requests sequentially.

    Args:
        url: The deployment HTTP endpoint URL.
        payloads: List of JSON-serializable request payloads.

    Returns:
        List of response dictionaries.
    """
    results = []
    total_start = time.monotonic()

    for i, payload in enumerate(payloads):
        logger.info("Sending request %d/%d...", i + 1, len(payloads))
        result = send_single_request(url, payload)
        results.append(result)

    total_ms = (time.monotonic() - total_start) * 1000
    logger.info(
        "Batch complete: %d requests in %.1fms (avg %.1fms/req)",
        len(results),
        total_ms,
        total_ms / max(len(results), 1),
    )
    return results


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--url",
        type=str,
        default="http://localhost:8000/",
        help="URL of the Ray Serve endpoint (default: http://localhost:8000/)",
    )
    parser.add_argument(
        "--input",
        type=str,
        help="Simple string input to send as the request payload",
    )
    parser.add_argument(
        "--json",
        type=str,
        help="JSON string to send as the request payload",
    )
    parser.add_argument(
        "--batch",
        type=str,
        help="Path to a JSONL file with one request payload per line",
    )
    parser.add_argument(
        "--count",
        type=int,
        default=1,
        help="Number of times to repeat the request (for load testing)",
    )
    args = parser.parse_args()

    # Determine the payload
    if args.json:
        payload = json.loads(args.json)
    elif args.input:
        payload = {"input": args.input}
    else:
        payload = {"input": "test_input"}

    if args.batch:
        # Load batch from JSONL file
        batch_path = Path(args.batch)
        if not batch_path.exists():
            logger.error("Batch file not found: %s", args.batch)
            sys.exit(1)
        payloads = []
        with open(batch_path) as f:
            for line in f:
                line = line.strip()
                if line:
                    payloads.append(json.loads(line))
        logger.info("Loaded %d requests from %s", len(payloads), args.batch)
        send_batch_requests(args.url, payloads)
    elif args.count > 1:
        payloads = [payload] * args.count
        send_batch_requests(args.url, payloads)
    else:
        send_single_request(args.url, payload)


if __name__ == "__main__":
    main()
