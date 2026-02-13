"""
Example model deployment class for Ray Serve.

This module provides a deployment class that demonstrates the pattern used
by Ray Serve to instantiate replica actors. Each replica maintains its own
state (e.g., a loaded model) and handles incoming requests independently.

The class mirrors the pattern from Ray Serve's Java StrategyOnRayServe demo,
adapted for Python's Ray Serve decorator-based API.
"""

from __future__ import annotations

import logging
import time
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)


class ModelDeployment:
    """A Ray Serve deployment class for serving ML model predictions.

    Each replica of this deployment loads a model into memory during
    initialization and serves predictions through the ``__call__`` or
    ``predict`` methods. The class maintains per-replica state including
    request counters and model references.

    This class can be used directly or subclassed for specific model types.

    Args:
        model_path: Path to the serialized model file. If None, a stub
            model is used for demonstration purposes.
        device: Device to load the model on (``"cpu"`` or ``"cuda"``).
        model_config: Additional model configuration parameters.

    Example:
        .. code-block:: python

            from ray import serve
            from src.deployment.model_deployment import ModelDeployment

            @serve.deployment(num_replicas=2)
            class MyModel(ModelDeployment):
                def __init__(self):
                    super().__init__(model_path="models/my_model.pkl")
    """

    def __init__(
        self,
        model_path: Optional[str] = None,
        device: str = "cpu",
        model_config: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.model_path = model_path
        self.device = device
        self.model_config = model_config or {}
        self.model: Any = None
        self.request_count: int = 0
        self._initialized = False

        self._load_model()

    def _load_model(self) -> None:
        """Load the model into memory.

        Override this method for custom model loading logic (e.g., loading
        a PyTorch model, TensorFlow SavedModel, or ONNX runtime session).
        """
        logger.info(
            "Loading model from '%s' on device '%s'",
            self.model_path or "<stub>",
            self.device,
        )

        if self.model_path is not None:
            try:
                import pickle
                from pathlib import Path

                model_file = Path(self.model_path)
                if model_file.exists():
                    with open(model_file, "rb") as f:
                        self.model = pickle.load(f)
                    logger.info("Model loaded successfully from %s", self.model_path)
                else:
                    logger.warning(
                        "Model file not found at %s, using stub model",
                        self.model_path,
                    )
                    self.model = self._create_stub_model()
            except Exception as e:
                logger.error("Failed to load model: %s. Using stub model.", e)
                self.model = self._create_stub_model()
        else:
            self.model = self._create_stub_model()

        self._initialized = True
        logger.info("Deployment replica initialized and ready to serve")

    def _create_stub_model(self) -> Any:
        """Create a simple stub model for demonstration.

        Returns:
            A callable that echoes its input with metadata.
        """

        def stub_predict(input_data: Any) -> Dict[str, Any]:
            return {
                "prediction": f"stub_result_for_{input_data}",
                "model": "stub",
                "confidence": 0.95,
            }

        return stub_predict

    async def __call__(self, request: Any) -> Dict[str, Any]:
        """Handle an incoming HTTP or programmatic request.

        This is the default entry point when using Ray Serve's HTTP
        integration. For HTTP requests, ``request`` is a Starlette Request
        object. For programmatic handle calls, it can be any serializable
        object.

        Args:
            request: The incoming request payload.

        Returns:
            Dictionary containing the prediction result and metadata.
        """
        return await self.predict(request)

    async def predict(self, request: Any) -> Dict[str, Any]:
        """Run model inference on the given input.

        Args:
            request: Input data for prediction. Can be a dict, string,
                or any serializable object.

        Returns:
            Dictionary with ``prediction``, ``request_id``, and
            ``latency_ms`` keys.
        """
        self.request_count += 1
        start_time = time.monotonic()

        # Extract input data from the request
        input_data = self._extract_input(request)

        # Run inference
        result = self._run_inference(input_data)

        latency_ms = (time.monotonic() - start_time) * 1000

        return {
            "prediction": result,
            "request_id": self.request_count,
            "latency_ms": round(latency_ms, 2),
        }

    def _extract_input(self, request: Any) -> Any:
        """Extract input data from various request formats.

        Args:
            request: Raw request (dict, string, or Starlette Request).

        Returns:
            Extracted input data suitable for model inference.
        """
        if isinstance(request, dict):
            return request.get("input", request)
        return request

    def _run_inference(self, input_data: Any) -> Any:
        """Execute model inference.

        Args:
            input_data: Pre-processed input data.

        Returns:
            Model prediction result.
        """
        if callable(self.model):
            return self.model(input_data)
        # For sklearn-like models with a predict method
        if hasattr(self.model, "predict"):
            return self.model.predict(input_data)
        raise RuntimeError("Model does not support prediction")

    def reconfigure(self, config: Dict[str, Any]) -> None:
        """Reconfigure the deployment with new user config.

        Called by Ray Serve when user_config is updated without
        restarting the replica.

        Args:
            config: New configuration parameters.
        """
        logger.info("Reconfiguring deployment with: %s", config)
        if "model_path" in config:
            self.model_path = config["model_path"]
            self._load_model()
        self.model_config.update(config)

    def check_health(self) -> None:
        """Health check method called periodically by Ray Serve.

        Raises:
            RuntimeError: If the replica is unhealthy.
        """
        if not self._initialized:
            raise RuntimeError("Replica not yet initialized")
        if self.model is None:
            raise RuntimeError("Model is not loaded")
