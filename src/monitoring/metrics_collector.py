"""
Metrics collection and reporting for Ray Serve deployments.

Provides a monitoring interface that queries Ray Serve's built-in metrics
and surfaces deployment health, replica counts, and performance statistics.
Mirrors the monitoring capabilities of RayServeMetrics from the Java API.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from ray import serve

logger = logging.getLogger(__name__)


@dataclass
class DeploymentMetrics:
    """Snapshot of metrics for a single deployment.

    Attributes:
        name: Deployment name.
        app_name: Parent application name.
        status: Current deployment status string.
        num_replicas: Number of running replicas.
        message: Status message from the controller.
        timestamp: Unix timestamp when metrics were collected.
    """

    name: str
    app_name: str
    status: str
    num_replicas: int = 0
    message: str = ""
    timestamp: float = field(default_factory=time.time)


@dataclass
class ApplicationMetrics:
    """Snapshot of metrics for an application and its deployments.

    Attributes:
        name: Application name.
        status: Current application status string.
        deployments: Metrics for each deployment in the application.
        timestamp: Unix timestamp when metrics were collected.
    """

    name: str
    status: str
    deployments: List[DeploymentMetrics] = field(default_factory=list)
    timestamp: float = field(default_factory=time.time)


class MetricsCollector:
    """Collects and reports metrics from the Ray Serve control plane.

    Periodically polls the Serve status API and maintains a history of
    metrics snapshots for trend analysis and alerting.

    Example:
        .. code-block:: python

            collector = MetricsCollector()
            metrics = collector.collect()
            for app in metrics:
                print(f"{app.name}: {app.status}")
                for dep in app.deployments:
                    print(f"  {dep.name}: {dep.status}")
    """

    def __init__(self, history_size: int = 100) -> None:
        self._history: List[List[ApplicationMetrics]] = []
        self._history_size = history_size

    def collect(self) -> List[ApplicationMetrics]:
        """Collect current metrics from the Serve control plane.

        Returns:
            List of ApplicationMetrics for all deployed applications.
        """
        try:
            status = serve.status()
        except Exception as e:
            logger.warning("Failed to collect Serve metrics: %s", e)
            return []

        app_metrics_list = []
        now = time.time()

        for app_name, app_status in status.applications.items():
            dep_metrics = []
            for dep_name, dep_status in app_status.deployments.items():
                dep_metrics.append(
                    DeploymentMetrics(
                        name=dep_name,
                        app_name=app_name,
                        status=dep_status.status.name,
                        message=dep_status.message or "",
                        timestamp=now,
                    )
                )

            app_metrics_list.append(
                ApplicationMetrics(
                    name=app_name,
                    status=app_status.status.name,
                    deployments=dep_metrics,
                    timestamp=now,
                )
            )

        # Store in history
        self._history.append(app_metrics_list)
        if len(self._history) > self._history_size:
            self._history = self._history[-self._history_size :]

        return app_metrics_list

    def get_history(self) -> List[List[ApplicationMetrics]]:
        """Return the full metrics history.

        Returns:
            List of metrics snapshots ordered by collection time.
        """
        return list(self._history)

    def print_status(self) -> None:
        """Print a human-readable status report to the logger."""
        metrics = self.collect()

        if not metrics:
            logger.info("No applications deployed")
            return

        for app in metrics:
            logger.info("Application '%s': %s", app.name, app.status)
            for dep in app.deployments:
                logger.info(
                    "  Deployment '%s': %s %s",
                    dep.name,
                    dep.status,
                    f"({dep.message})" if dep.message else "",
                )
