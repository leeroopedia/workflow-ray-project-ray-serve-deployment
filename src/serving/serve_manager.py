"""
Serve lifecycle manager for the Ray Serve deployment workflow.

Orchestrates the complete deployment lifecycle: initialization of the
Serve control plane, deployment of applications, request handling,
monitoring, and graceful shutdown. Corresponds to the 7-step workflow
described in the Ray Serve Deployment workflow specification.
"""

from __future__ import annotations

import logging
import time
from typing import Any, Dict, List, Optional

import ray
from ray import serve

from src.deployment.deployment_config import DeploymentConfig
from src.serving.application_builder import ApplicationBuilder

logger = logging.getLogger(__name__)


class ServeManager:
    """Manages the lifecycle of a Ray Serve deployment.

    Implements the complete 7-step Ray Serve deployment workflow:

    1. Initialize Serve control plane (Ray + Serve startup)
    2. Define deployment class (handled by ApplicationBuilder)
    3. Configure and bind deployment (handled by ApplicationBuilder)
    4. Deploy application (``serve.run()``)
    5. Send requests to deployment (via DeploymentHandle)
    6. Monitor and scale (status checks)
    7. Shutdown Serve (``serve.shutdown()``)

    Args:
        config: Deployment configuration.

    Example:
        .. code-block:: python

            config = DeploymentConfig.from_yaml("config/default.yaml")
            manager = ServeManager(config)
            manager.start()
            manager.deploy()
            result = manager.send_request({"input": "test"})
            manager.shutdown()
    """

    def __init__(self, config: DeploymentConfig) -> None:
        self.config = config
        self._handle: Optional[serve.handle.DeploymentHandle] = None
        self._is_running = False

    def start(self) -> None:
        """Step 1: Initialize the Ray runtime and Serve control plane.

        Starts Ray (if not already running) and initializes the Serve
        controller, HTTP proxies, and internal actors.

        Raises:
            RuntimeError: If Ray or Serve fails to start.
        """
        logger.info("Step 1: Initializing Ray Serve control plane...")

        # Initialize Ray if not already running
        if not ray.is_initialized():
            logger.info("Starting Ray runtime...")
            ray.init(
                namespace="serve",
                logging_level=self.config.log_level,
            )
            logger.info("Ray runtime initialized")
        else:
            logger.info("Ray runtime already initialized")

        logger.info(
            "Serve control plane ready (HTTP: %s:%d)",
            self.config.http_host,
            self.config.http_port,
        )

    def deploy(self) -> serve.handle.DeploymentHandle:
        """Steps 2-4: Build and deploy the application.

        Constructs the deployment from the configuration, binds it into
        an application, and deploys it to the Serve control plane.

        Returns:
            A DeploymentHandle for sending requests to the deployment.

        Raises:
            RuntimeError: If the deployment fails.
        """
        logger.info("Steps 2-4: Building and deploying application...")

        # Step 2 & 3: Build the application (class resolution + binding)
        builder = ApplicationBuilder(self.config)
        app = builder.build()

        # Step 4: Deploy to the Serve control plane
        logger.info(
            "Deploying application '%s' with route prefix '%s'...",
            self.config.app_name,
            self.config.route_prefix,
        )

        self._handle = serve.run(
            app,
            name=self.config.app_name,
            route_prefix=self.config.route_prefix,
        )

        self._is_running = True
        logger.info(
            "Application '%s' deployed successfully. "
            "HTTP endpoint: http://%s:%d%s",
            self.config.app_name,
            self.config.http_host,
            self.config.http_port,
            self.config.route_prefix,
        )

        return self._handle

    def send_request(self, request_data: Any) -> Any:
        """Step 5: Send a request to the deployed application.

        Uses the DeploymentHandle to route a request to one of the
        deployment's replicas and returns the result.

        Args:
            request_data: The input data to send to the deployment.

        Returns:
            The prediction result from the deployment.

        Raises:
            RuntimeError: If no deployment is running.
        """
        if self._handle is None:
            raise RuntimeError(
                "No deployment is running. Call deploy() first."
            )

        logger.debug("Step 5: Sending request to deployment...")
        response = self._handle.remote(request_data)
        result = response.result()
        logger.debug("Received response: %s", result)
        return result

    def send_requests_batch(
        self, requests: List[Any], method: Optional[str] = None
    ) -> List[Any]:
        """Send multiple requests concurrently and collect results.

        Fires all requests in parallel (non-blocking) and then waits
        for all results, which is more efficient than sequential blocking.

        Args:
            requests: List of request payloads.
            method: Optional method name to invoke on the deployment.

        Returns:
            List of results in the same order as the input requests.

        Raises:
            RuntimeError: If no deployment is running.
        """
        if self._handle is None:
            raise RuntimeError(
                "No deployment is running. Call deploy() first."
            )

        logger.info("Sending batch of %d requests...", len(requests))

        # Fire all requests concurrently
        handle = self._handle
        if method:
            handle = handle.method(method)

        responses = [handle.remote(req) for req in requests]

        # Collect all results
        results = [resp.result() for resp in responses]

        logger.info("Batch of %d requests completed", len(results))
        return results

    def get_status(self) -> Dict[str, Any]:
        """Step 6: Get the current status of deployed applications.

        Queries the Serve control plane for deployment health, replica
        counts, and other status information.

        Returns:
            Dictionary containing application and deployment status.
        """
        logger.info("Step 6: Checking deployment status...")

        status = serve.status()
        app_statuses = {}

        for app_name, app_status in status.applications.items():
            deployments = {}
            for dep_name, dep_status in app_status.deployments.items():
                deployments[dep_name] = {
                    "status": dep_status.status.name,
                    "message": dep_status.message,
                }
            app_statuses[app_name] = {
                "status": app_status.status.name,
                "deployments": deployments,
            }

        result = {
            "applications": app_statuses,
            "is_running": self._is_running,
        }

        logger.info("Status: %s", result)
        return result

    def shutdown(self) -> None:
        """Step 7: Shut down the Serve system and all deployments.

        Terminates all deployment replicas, the controller actor, and
        HTTP proxy actors. After shutdown, ``deploy()`` must be called
        again to serve new requests.
        """
        logger.info("Step 7: Shutting down Ray Serve...")

        try:
            serve.shutdown()
            logger.info("Ray Serve shut down successfully")
        except Exception as e:
            logger.warning("Error during Serve shutdown: %s", e)

        self._handle = None
        self._is_running = False

        # Optionally shut down Ray as well
        if ray.is_initialized():
            ray.shutdown()
            logger.info("Ray runtime shut down")

    def run_workflow(self, requests: Optional[List[Any]] = None) -> List[Any]:
        """Execute the complete 7-step deployment workflow.

        Convenience method that runs all workflow steps in sequence:
        start, deploy, send requests, check status, and shutdown.

        Args:
            requests: Optional list of requests to process. If None,
                a single test request is sent.

        Returns:
            List of prediction results.
        """
        results = []

        try:
            # Step 1: Initialize
            self.start()

            # Steps 2-4: Deploy
            self.deploy()

            # Step 5: Send requests
            if requests is None:
                requests = [{"input": "test_input"}]

            results = self.send_requests_batch(requests)

            # Step 6: Monitor
            self.get_status()

        finally:
            # Step 7: Shutdown
            self.shutdown()

        return results
