"""
Application builder for constructing Ray Serve deployments.

Provides a fluent builder API (inspired by Ray Serve Java's DeploymentCreator)
that configures and binds deployment classes into deployable Application objects.
"""

from __future__ import annotations

import importlib
import logging
from typing import Any, Callable, Dict, Optional, Type

from ray import serve

from src.deployment.deployment_config import AutoscalingConfig, DeploymentConfig

logger = logging.getLogger(__name__)


class ApplicationBuilder:
    """Builds Ray Serve deployment applications from configuration.

    Translates a :class:`DeploymentConfig` into a bound Ray Serve deployment
    ready for ``serve.run()``. Handles class resolution, decorator application,
    and argument binding.

    The builder follows the same conceptual pattern as Ray Serve Java's
    ``DeploymentCreator`` — configure, then bind to produce a deployable
    application.

    Args:
        config: Deployment configuration to build from.

    Example:
        .. code-block:: python

            config = DeploymentConfig.from_yaml("config/default.yaml")
            builder = ApplicationBuilder(config)
            app = builder.build()
            handle = serve.run(app, name=config.app_name)
    """

    def __init__(self, config: DeploymentConfig) -> None:
        self.config = config

    def _resolve_class(self) -> Type:
        """Resolve the deployment class from its fully qualified name.

        Returns:
            The deployment class.

        Raises:
            ImportError: If the module or class cannot be found.
        """
        class_path = self.config.deployment_class
        module_path, class_name = class_path.rsplit(".", 1)

        logger.info(
            "Resolving deployment class: %s from module %s",
            class_name,
            module_path,
        )

        module = importlib.import_module(module_path)
        cls = getattr(module, class_name)
        return cls

    def _build_ray_actor_options(self) -> Dict[str, Any]:
        """Build Ray actor options from the resource configuration.

        Returns:
            Dictionary of ray_actor_options for the deployment decorator.
        """
        options: Dict[str, Any] = {
            "num_cpus": self.config.num_cpus,
        }
        if self.config.num_gpus > 0:
            options["num_gpus"] = self.config.num_gpus
        if self.config.custom_resources:
            options["resources"] = self.config.custom_resources
        return options

    def _build_deployment_options(self) -> Dict[str, Any]:
        """Build the deployment decorator keyword arguments.

        Returns:
            Dictionary of options for ``@serve.deployment()``.
        """
        options: Dict[str, Any] = {
            "name": self.config.name,
            "max_ongoing_requests": self.config.max_ongoing_requests,
            "health_check_period_s": self.config.health_check_period_s,
            "health_check_timeout_s": self.config.health_check_timeout_s,
            "graceful_shutdown_wait_loop_s": self.config.graceful_shutdown_wait_loop_s,
            "graceful_shutdown_timeout_s": self.config.graceful_shutdown_timeout_s,
            "ray_actor_options": self._build_ray_actor_options(),
        }

        if self.config.autoscaling.enabled:
            options["autoscaling_config"] = self.config.autoscaling.to_serve_config()
            logger.info(
                "Autoscaling enabled: min=%d, max=%d, target_ongoing=%d",
                self.config.autoscaling.min_replicas,
                self.config.autoscaling.max_replicas,
                self.config.autoscaling.target_ongoing_requests,
            )
        else:
            options["num_replicas"] = self.config.num_replicas
            logger.info(
                "Fixed scaling: %d replica(s)", self.config.num_replicas
            )

        return options

    def build(self) -> serve.Application:
        """Build a deployable Ray Serve Application.

        Resolves the deployment class, applies the ``@serve.deployment``
        decorator with the configured options, and binds constructor
        arguments to produce an Application object.

        Returns:
            A bound Ray Serve Application ready for ``serve.run()``.

        Raises:
            ImportError: If the deployment class cannot be resolved.
            ValueError: If the configuration is invalid.
        """
        self.config.validate()

        deployment_cls = self._resolve_class()
        deployment_options = self._build_deployment_options()

        logger.info(
            "Building deployment '%s' with class %s",
            self.config.name,
            deployment_cls.__name__,
        )

        # Apply the @serve.deployment decorator programmatically
        decorated = serve.deployment(**deployment_options)(deployment_cls)

        # Bind constructor arguments
        init_args = self.config.init_args or {}
        app = decorated.bind(**init_args)

        logger.info("Application built successfully for deployment '%s'", self.config.name)
        return app

    @classmethod
    def from_class(
        cls,
        deployment_cls: Type,
        name: str = "default",
        num_replicas: int = 1,
        max_ongoing_requests: int = 100,
        route_prefix: str = "/",
        num_cpus: float = 1.0,
        num_gpus: float = 0.0,
        autoscaling_config: Optional[AutoscalingConfig] = None,
        **init_kwargs: Any,
    ) -> serve.Application:
        """Build an application directly from a class and parameters.

        Convenience method for programmatic usage without a YAML config file.

        Args:
            deployment_cls: The class to deploy.
            name: Deployment name.
            num_replicas: Number of replicas.
            max_ongoing_requests: Max concurrent requests per replica.
            route_prefix: HTTP route prefix.
            num_cpus: CPUs per replica.
            num_gpus: GPUs per replica.
            autoscaling_config: Optional autoscaling configuration.
            **init_kwargs: Constructor arguments for the deployment class.

        Returns:
            A bound Ray Serve Application.

        Example:
            .. code-block:: python

                from src.deployment.model_deployment import ModelDeployment

                app = ApplicationBuilder.from_class(
                    ModelDeployment,
                    name="my_model",
                    num_replicas=2,
                    model_path="models/my_model.pkl",
                )
                handle = serve.run(app)
        """
        options: Dict[str, Any] = {
            "name": name,
            "max_ongoing_requests": max_ongoing_requests,
            "ray_actor_options": {"num_cpus": num_cpus},
        }

        if num_gpus > 0:
            options["ray_actor_options"]["num_gpus"] = num_gpus

        if autoscaling_config and autoscaling_config.enabled:
            autoscaling_config.validate()
            options["autoscaling_config"] = autoscaling_config.to_serve_config()
        else:
            options["num_replicas"] = num_replicas

        decorated = serve.deployment(**options)(deployment_cls)
        return decorated.bind(**init_kwargs)
