"""
Deployment and autoscaling configuration for Ray Serve deployments.

Mirrors the configuration patterns from Ray Serve's Java DeploymentConfig
and AutoscalingConfig classes, adapted for Python's Ray Serve API.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Optional

import yaml

logger = logging.getLogger(__name__)


@dataclass
class AutoscalingConfig:
    """Autoscaling policy configuration for a Ray Serve deployment.

    Controls how the Serve controller adjusts replica counts based on
    request load metrics.

    Attributes:
        enabled: Whether autoscaling is active.
        min_replicas: Minimum number of replicas to maintain.
        max_replicas: Maximum number of replicas to scale to.
        target_ongoing_requests: Target queue depth per replica that
            triggers scaling decisions.
        metrics_interval_s: Seconds between autoscaling metrics collection.
        look_back_period_s: Window size for averaging metrics.
        smoothing_factor: Dampening factor for scaling decisions (1.0 = none).
        downscale_delay_s: Cooldown before scaling down.
        upscale_delay_s: Cooldown before scaling up.
    """

    enabled: bool = False
    min_replicas: int = 1
    max_replicas: int = 1
    target_ongoing_requests: int = 1
    metrics_interval_s: float = 10.0
    look_back_period_s: float = 30.0
    smoothing_factor: float = 1.0
    downscale_delay_s: float = 600.0
    upscale_delay_s: float = 30.0

    def validate(self) -> None:
        """Validate autoscaling configuration values.

        Raises:
            ValueError: If any configuration value is out of range.
        """
        if self.min_replicas < 0:
            raise ValueError(f"min_replicas must be >= 0, got {self.min_replicas}")
        if self.max_replicas < self.min_replicas:
            raise ValueError(
                f"max_replicas ({self.max_replicas}) must be >= "
                f"min_replicas ({self.min_replicas})"
            )
        if self.target_ongoing_requests < 1:
            raise ValueError(
                f"target_ongoing_requests must be >= 1, "
                f"got {self.target_ongoing_requests}"
            )
        if self.smoothing_factor <= 0 or self.smoothing_factor > 1.0:
            raise ValueError(
                f"smoothing_factor must be in (0, 1.0], got {self.smoothing_factor}"
            )

    def to_serve_config(self) -> Dict[str, Any]:
        """Convert to Ray Serve autoscaling_config dict format.

        Returns:
            Dictionary compatible with Ray Serve's deployment options.
        """
        return {
            "min_replicas": self.min_replicas,
            "max_replicas": self.max_replicas,
            "target_ongoing_requests": self.target_ongoing_requests,
            "metrics_interval_s": self.metrics_interval_s,
            "look_back_period_s": self.look_back_period_s,
            "smoothing_factor": self.smoothing_factor,
            "downscale_delay_s": self.downscale_delay_s,
            "upscale_delay_s": self.upscale_delay_s,
        }


@dataclass
class DeploymentConfig:
    """Complete configuration for a Ray Serve deployment.

    Encapsulates all settings needed to deploy, scale, and manage a
    serving application, including replica counts, resource requirements,
    health check parameters, and autoscaling policies.

    Attributes:
        name: Deployment name used as identifier in the control plane.
        deployment_class: Fully qualified Python class path for the deployment.
        app_name: Application name (groups related deployments).
        route_prefix: HTTP route prefix for the deployment endpoint.
        num_replicas: Fixed number of replicas (ignored if autoscaling enabled).
        max_ongoing_requests: Max concurrent requests per replica.
        init_args: Constructor arguments passed to the deployment class.
        num_cpus: CPUs allocated per replica.
        num_gpus: GPUs allocated per replica.
        custom_resources: Custom Ray resources per replica.
        autoscaling: Autoscaling policy configuration.
        health_check_period_s: Seconds between health check probes.
        health_check_timeout_s: Timeout for a single health check.
        graceful_shutdown_wait_loop_s: Wait between shutdown drain checks.
        graceful_shutdown_timeout_s: Max time for graceful shutdown.
        http_host: HTTP server bind address.
        http_port: HTTP server port.
        log_level: Logging level string.
        log_format: Logging format string.
    """

    name: str = "my_model"
    deployment_class: str = "src.deployment.model_deployment.ModelDeployment"
    app_name: str = "default"
    route_prefix: str = "/"
    num_replicas: int = 1
    max_ongoing_requests: int = 100
    init_args: Dict[str, Any] = field(default_factory=dict)
    num_cpus: float = 1.0
    num_gpus: float = 0.0
    custom_resources: Dict[str, float] = field(default_factory=dict)
    autoscaling: AutoscalingConfig = field(default_factory=AutoscalingConfig)
    health_check_period_s: float = 10.0
    health_check_timeout_s: float = 30.0
    graceful_shutdown_wait_loop_s: float = 2.0
    graceful_shutdown_timeout_s: float = 20.0
    http_host: str = "0.0.0.0"
    http_port: int = 8000
    log_level: str = "INFO"
    log_format: str = "%(asctime)s | %(levelname)s | %(name)s | %(message)s"

    def validate(self) -> None:
        """Validate the deployment configuration.

        Raises:
            ValueError: If any configuration value is invalid.
        """
        if not self.name:
            raise ValueError("Deployment name must not be empty")
        if self.num_replicas < 1 and not self.autoscaling.enabled:
            raise ValueError(
                f"num_replicas must be >= 1 when autoscaling is disabled, "
                f"got {self.num_replicas}"
            )
        if self.max_ongoing_requests < 1:
            raise ValueError(
                f"max_ongoing_requests must be >= 1, "
                f"got {self.max_ongoing_requests}"
            )
        if self.route_prefix and not self.route_prefix.startswith("/"):
            raise ValueError(
                f"route_prefix must start with '/', got '{self.route_prefix}'"
            )
        if self.autoscaling.enabled:
            self.autoscaling.validate()

    @classmethod
    def from_yaml(cls, config_path: str) -> DeploymentConfig:
        """Load configuration from a YAML file.

        Args:
            config_path: Path to the YAML configuration file.

        Returns:
            A populated DeploymentConfig instance.

        Raises:
            FileNotFoundError: If the config file does not exist.
            yaml.YAMLError: If the YAML is malformed.
        """
        path = Path(config_path)
        if not path.exists():
            raise FileNotFoundError(f"Config file not found: {config_path}")

        with open(path) as f:
            raw = yaml.safe_load(f)

        logger.info("Loading configuration from %s", config_path)

        app_cfg = raw.get("application", {})
        dep_cfg = raw.get("deployment", {})
        res_cfg = raw.get("resources", {})
        auto_cfg = raw.get("autoscaling", {})
        hc_cfg = raw.get("health_check", {})
        gs_cfg = raw.get("graceful_shutdown", {})
        http_cfg = raw.get("http", {})
        log_cfg = raw.get("logging", {})

        autoscaling = AutoscalingConfig(
            enabled=auto_cfg.get("enabled", False),
            min_replicas=auto_cfg.get("min_replicas", 1),
            max_replicas=auto_cfg.get("max_replicas", 1),
            target_ongoing_requests=auto_cfg.get("target_ongoing_requests", 1),
            metrics_interval_s=auto_cfg.get("metrics_interval_s", 10.0),
            look_back_period_s=auto_cfg.get("look_back_period_s", 30.0),
            smoothing_factor=auto_cfg.get("smoothing_factor", 1.0),
            downscale_delay_s=auto_cfg.get("downscale_delay_s", 600.0),
            upscale_delay_s=auto_cfg.get("upscale_delay_s", 30.0),
        )

        return cls(
            name=dep_cfg.get("name", "my_model"),
            deployment_class=dep_cfg.get(
                "deployment_class",
                "src.deployment.model_deployment.ModelDeployment",
            ),
            app_name=app_cfg.get("name", "default"),
            route_prefix=app_cfg.get("route_prefix", "/"),
            num_replicas=dep_cfg.get("num_replicas", 1),
            max_ongoing_requests=dep_cfg.get("max_ongoing_requests", 100),
            init_args=dep_cfg.get("init_args", {}),
            num_cpus=res_cfg.get("num_cpus", 1.0),
            num_gpus=res_cfg.get("num_gpus", 0.0),
            custom_resources=res_cfg.get("custom_resources", {}),
            autoscaling=autoscaling,
            health_check_period_s=hc_cfg.get("period_s", 10.0),
            health_check_timeout_s=hc_cfg.get("timeout_s", 30.0),
            graceful_shutdown_wait_loop_s=gs_cfg.get("wait_loop_s", 2.0),
            graceful_shutdown_timeout_s=gs_cfg.get("timeout_s", 20.0),
            http_host=http_cfg.get("host", "0.0.0.0"),
            http_port=http_cfg.get("port", 8000),
            log_level=log_cfg.get("level", "INFO"),
            log_format=log_cfg.get(
                "format",
                "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
            ),
        )
