"""Garcon logger module"""

import logging
from typing import Any

LOGGER_PREFIX = "garcon"


class GarconLogger:
    """This class is meant to be extended to get the Garcon logger feature.

    The logger injects the execution context into the logger name.
    """

    logger_name: str | None

    @property
    def logger(self) -> logging.Logger:
        """Return the appropriate logger. Default to LOGGER_PREFIX if
        no logger name was set.

        Return:
            logging.Logger: a logger object
        """
        return logging.getLogger(getattr(self, "logger_name", None) or LOGGER_PREFIX)

    def set_log_context(self, execution_context: dict[str, Any]) -> None:
        """Set a logger name with execution context passed in.

        Args:
            execution_context (dict): execution context information
        """
        if (
            "execution.domain" in execution_context
            and "execution.workflow_id" in execution_context
            and "execution.run_id" in execution_context
        ):
            self.logger_name = get_logger_namespace(execution_context)

    def unset_log_context(self) -> None:
        """Unset the logger name."""
        self.logger_name = None


def get_logger_namespace(execution_context: dict[str, Any]) -> str:
    """Return the logger namespace for a given execution context.

    Args:
        execution_context (dict): execution context information
    """
    return ".".join(
        [
            LOGGER_PREFIX,
            str(execution_context.get("execution.domain")),
            str(execution_context.get("execution.workflow_id")),
            str(execution_context.get("execution.run_id")),
        ]
    )
