"""Tests for the ModelDeployment class."""

import asyncio

import pytest

from src.deployment.model_deployment import ModelDeployment


class TestModelDeployment:
    """Tests for ModelDeployment initialization and inference."""

    def test_init_with_stub_model(self) -> None:
        deployment = ModelDeployment()
        assert deployment.model is not None
        assert deployment._initialized is True
        assert deployment.request_count == 0

    def test_init_with_nonexistent_model_path(self) -> None:
        deployment = ModelDeployment(model_path="/nonexistent/model.pkl")
        # Should fall back to stub model without crashing
        assert deployment.model is not None
        assert deployment._initialized is True

    def test_predict_returns_result(self) -> None:
        deployment = ModelDeployment()
        result = asyncio.run(deployment.predict({"input": "test"}))
        assert "prediction" in result
        assert "request_id" in result
        assert "latency_ms" in result
        assert result["request_id"] == 1

    def test_predict_increments_counter(self) -> None:
        deployment = ModelDeployment()
        asyncio.run(deployment.predict("input_1"))
        asyncio.run(deployment.predict("input_2"))
        assert deployment.request_count == 2

    def test_call_delegates_to_predict(self) -> None:
        deployment = ModelDeployment()
        result = asyncio.run(deployment({"input": "test"}))
        assert "prediction" in result

    def test_check_health_passes(self) -> None:
        deployment = ModelDeployment()
        deployment.check_health()  # Should not raise

    def test_check_health_fails_when_not_initialized(self) -> None:
        deployment = ModelDeployment()
        deployment._initialized = False
        with pytest.raises(RuntimeError, match="not yet initialized"):
            deployment.check_health()

    def test_check_health_fails_when_model_is_none(self) -> None:
        deployment = ModelDeployment()
        deployment.model = None
        with pytest.raises(RuntimeError, match="not loaded"):
            deployment.check_health()

    def test_reconfigure_updates_config(self) -> None:
        deployment = ModelDeployment()
        deployment.reconfigure({"custom_key": "custom_value"})
        assert deployment.model_config["custom_key"] == "custom_value"

    def test_extract_input_from_dict(self) -> None:
        deployment = ModelDeployment()
        result = deployment._extract_input({"input": "hello"})
        assert result == "hello"

    def test_extract_input_from_string(self) -> None:
        deployment = ModelDeployment()
        result = deployment._extract_input("raw_string")
        assert result == "raw_string"
