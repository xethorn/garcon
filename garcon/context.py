"""

Context
=======

Context carries information that have been retrieved from the different SWF
events of an execution.
"""

import json
from dataclasses import dataclass, field
from typing import Any

from garcon.sdk.swf.types import SwfEvent


def _decode_json(raw: str | None) -> dict[str, Any]:
    """Decode a SWF JSON payload, raising a clear error on bad input.

    Args:
        raw (str): the JSON string from a SWF event, or ``None``.

    Return:
        dict: the decoded JSON object, or ``{}`` when ``raw`` is empty.

    Raises:
        ValueError: if ``raw`` is not valid JSON or does not decode to
            a JSON object.
    """
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, TypeError) as exc:
        raise ValueError(f"Invalid JSON payload in SWF event: {raw!r}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"SWF JSON payload must be an object, got {parsed!r}")
    return parsed


@dataclass(eq=False)
class ExecutionContext:
    """Create the execution context.

    An execution context gathers the execution input and the result of all
    the activities that have successfully ran. It also adds the execution
    input into the mix (for logger purposes).

    Args:
        events (list): optional list of all the events.
    """

    events: list[SwfEvent] | None = field(default=None, repr=False, compare=False)
    current: dict[str, Any] = field(default_factory=dict)
    workflow_input: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Populate the context from ``events``, if any were given."""
        if self.events:
            for event in self.events:
                self.add(event)

    def add(self, event: SwfEvent) -> None:
        """Add an event into the execution context.

        The events are the ones coming from SWF directly (so the fields are the
        ones we expect).

        Args:
            event (SwfEvent): the event to add to the context.
        """
        event_type = event.get("eventType")
        if event_type == "ActivityTaskCompleted":
            self.add_activity_result(event)
        elif event_type == "WorkflowExecutionStarted":
            self.set_execution_input(event)

    def set_workflow_execution_info(
        self, execution_info: dict[str, Any], domain: str
    ) -> None:
        """Add the workflow execution info.

        Workflow execution info contains the domain, workflow id and run id.
        This allows the logger to properly namespace the messages and
        facilitate debugging.

        Args:
            execution_info (dict): the execution information.
            domain (str): the current domain
        """
        if (
            "workflowExecution" in execution_info
            and "workflowId" in execution_info["workflowExecution"]
            and "runId" in execution_info["workflowExecution"]
        ):
            workflow_execution = execution_info["workflowExecution"]
            self.current.update(
                {
                    "execution.domain": domain,
                    "execution.workflow_id": workflow_execution["workflowId"],
                    "execution.run_id": workflow_execution["runId"],
                }
            )

    def set_execution_input(self, execution_event: SwfEvent) -> None:
        """Add the workflow execution input.

        Please note the input within the execution event should always be a
        JSON string.

        Args:
            execution_event (SwfEvent): the execution event information.
        """
        attributes = (
            execution_event.get("workflowExecutionStartedEventAttributes") or {}
        )
        result = _decode_json(attributes.get("input"))
        if result:
            self.workflow_input = result
            self.current.update(result)

    def add_activity_result(self, activity_event: SwfEvent) -> None:
        """Add an activity result.

        Please note: the result of an activity event should always be a JSON
        string.

        Args:
            activity_event (SwfEvent): the activity event information.
        """
        attributes = activity_event.get("activityTaskCompletedEventAttributes") or {}
        result = _decode_json(attributes.get("result"))
        if result:
            self.current.update(result)
