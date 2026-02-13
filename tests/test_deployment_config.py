"""Tests for deployment configuration loading and validation."""

import os
import tempfile
from pathlib import Path

import pytest
import yaml

from src.deployment.deployment_config import AutoscalingConfig, DeploymentConfig


class TestAutoscalingConfig:
    """Tests for AutoscalingConfig validation."""

    def test_defaults(self) -> None:
        config = AutoscalingConfig()
        assert config.min_replicas == 1
        assert config.max_replicas == 1
        assert config.target_ongoing_requests == 1
        assert config.smoothing_factor == 1.0

    def test_valid_config(self) -> None:
        config = AutoscalingConfig(
            min_replicas=2, max_replicas=10, target_ongoing_requests=5
        )
        config.validate()  # Should not raise

    def test_invalid_min_replicas(self) -> None:
        config = AutoscalingConfig(min_replicas=-1)
        with pytest.raises(ValueError, match="min_replicas"):
            config.validate()

    def test_max_less_than_min(self) -> None:
        config = AutoscalingConfig(min_replicas=5, max_replicas=2)
        with pytest.raises(ValueError, match="max_replicas"):
            config.validate()

    def test_invalid_smoothing_factor(self) -> None:
        config = AutoscalingConfig(smoothing_factor=0.0)
        with pytest.raises(ValueError, match="smoothing_factor"):
            config.validate()

    def test_to_serve_config(self) -> None:
        config = AutoscalingConfig(min_replicas=2, max_replicas=10)
        serve_config = config.to_serve_config()
        assert serve_config["min_replicas"] == 2
        assert serve_config["max_replicas"] == 10
        assert "enabled" not in serve_config  # Not part of Serve API


class TestDeploymentConfig:
    """Tests for DeploymentConfig loading and validation."""

    def test_defaults(self) -> None:
        config = DeploymentConfig()
        assert config.name == "my_model"
        assert config.num_replicas == 1
        assert config.max_ongoing_requests == 100
        assert config.http_port == 8000

    def test_valid_config(self) -> None:
        config = DeploymentConfig(name="test", num_replicas=3)
        config.validate()  # Should not raise

    def test_empty_name(self) -> None:
        config = DeploymentConfig(name="")
        with pytest.raises(ValueError, match="name"):
            config.validate()

    def test_invalid_route_prefix(self) -> None:
        config = DeploymentConfig(route_prefix="no-slash")
        with pytest.raises(ValueError, match="route_prefix"):
            config.validate()

    def test_from_yaml(self) -> None:
        yaml_content = {
            "application": {"name": "test_app", "route_prefix": "/api"},
            "deployment": {
                "name": "test_model",
                "num_replicas": 3,
                "max_ongoing_requests": 50,
            },
            "resources": {"num_cpus": 2.0, "num_gpus": 1.0},
            "autoscaling": {"enabled": False},
            "health_check": {"period_s": 5.0},
            "graceful_shutdown": {"wait_loop_s": 1.0},
            "http": {"host": "127.0.0.1", "port": 9000},
            "logging": {"level": "DEBUG"},
        }

        with tempfile.NamedTemporaryFile(
            mode="w", suffix=".yaml", delete=False
        ) as f:
            yaml.dump(yaml_content, f)
            f.flush()
            config = DeploymentConfig.from_yaml(f.name)

        os.unlink(f.name)

        assert config.app_name == "test_app"
        assert config.route_prefix == "/api"
        assert config.name == "test_model"
        assert config.num_replicas == 3
        assert config.max_ongoing_requests == 50
        assert config.num_cpus == 2.0
        assert config.num_gpus == 1.0
        assert config.http_host == "127.0.0.1"
        assert config.http_port == 9000
        assert config.log_level == "DEBUG"

    def test_from_yaml_file_not_found(self) -> None:
        with pytest.raises(FileNotFoundError):
            DeploymentConfig.from_yaml("/nonexistent/config.yaml")

    def test_autoscaling_validation_triggered(self) -> None:
        config = DeploymentConfig(
            autoscaling=AutoscalingConfig(
                enabled=True, min_replicas=5, max_replicas=2
            )
        )
        with pytest.raises(ValueError, match="max_replicas"):
            config.validate()
