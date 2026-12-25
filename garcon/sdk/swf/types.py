"""Typed shapes for the AWS SWF payloads Garcon consumes.

These are the boundary types: raw boto3 responses are checked against
them here, and the rest of the codebase consumes typed values instead of
``dict.get(...)`` chains that silently return ``None`` on a missing key.
"""

from typing import Any, Protocol, TypedDict


class ActivityType(TypedDict):
    name: str
    version: str


class ActivityTaskScheduledAttributes(TypedDict, total=False):
    activityId: str
    activityType: ActivityType
    input: str


class ActivityTaskCompletedAttributes(TypedDict, total=False):
    scheduledEventId: int
    result: str


class ActivityTaskFailedAttributes(TypedDict, total=False):
    scheduledEventId: int
    reason: str


class WorkflowExecutionStartedAttributes(TypedDict, total=False):
    input: str
    workflowType: ActivityType


class SwfEvent(TypedDict, total=False):
    eventId: int
    eventType: str
    activityTaskScheduledEventAttributes: ActivityTaskScheduledAttributes
    activityTaskCompletedEventAttributes: ActivityTaskCompletedAttributes
    activityTaskFailedEventAttributes: ActivityTaskFailedAttributes
    workflowExecutionStartedEventAttributes: WorkflowExecutionStartedAttributes


class WorkflowExecution(TypedDict, total=False):
    workflowId: str
    runId: str


class DecisionTaskPoll(TypedDict, total=False):
    taskToken: str
    events: list[SwfEvent]
    nextPageToken: str
    workflowExecution: WorkflowExecution


class ActivityTaskPoll(TypedDict, total=False):
    activityId: str
    taskToken: str
    input: str


class SwfClient(Protocol):
    """The subset of the boto3 SWF client Garcon uses.

    A Protocol (not ``MagicMock(spec=...)``) so tests and fakes satisfy
    the same contract the production client does.
    """

    def poll_for_decision_task(self, **kwargs: Any) -> DecisionTaskPoll:
        """Poll for the next decision task.

        Args:
            **kwargs: arguments forwarded to the boto3 SWF client.

        Return:
            The boto3 response.
        """
        ...

    def poll_for_activity_task(self, **kwargs: Any) -> ActivityTaskPoll:
        """Poll for the next activity task.

        Args:
            **kwargs: arguments forwarded to the boto3 SWF client.

        Return:
            The boto3 response.
        """
        ...

    def respond_decision_task_completed(self, **kwargs: Any) -> Any:
        """Submit decisions for a decision task.

        Args:
            **kwargs: arguments forwarded to the boto3 SWF client.

        Return:
            The boto3 response.
        """
        ...

    def respond_activity_task_completed(self, **kwargs: Any) -> Any:
        """Report an activity task completed.

        Args:
            **kwargs: arguments forwarded to the boto3 SWF client.

        Return:
            The boto3 response.
        """
        ...

    def respond_activity_task_failed(self, **kwargs: Any) -> Any:
        """Report an activity task failed.

        Args:
            **kwargs: arguments forwarded to the boto3 SWF client.

        Return:
            The boto3 response.
        """
        ...

    def record_activity_task_heartbeat(self, **kwargs: Any) -> Any:
        """Record a heartbeat for an activity task.

        Args:
            **kwargs: arguments forwarded to the boto3 SWF client.

        Return:
            The boto3 response.
        """
        ...

    def register_domain(self, **kwargs: Any) -> Any:
        """Register a workflow domain.

        Args:
            **kwargs: arguments forwarded to the boto3 SWF client.

        Return:
            The boto3 response.
        """
        ...

    def register_workflow_type(self, **kwargs: Any) -> Any:
        """Register a workflow type.

        Args:
            **kwargs: arguments forwarded to the boto3 SWF client.

        Return:
            The boto3 response.
        """
        ...

    def register_activity_type(self, **kwargs: Any) -> Any:
        """Register an activity type.

        Args:
            **kwargs: arguments forwarded to the boto3 SWF client.

        Return:
            The boto3 response.
        """
        ...


# Already-exists error codes from the SWF API: registering a type that
# is already registered is idempotent, not a failure.
ALREADY_EXISTS_CODES = frozenset(
    {
        "DomainAlreadyExistsException",
        "WorkflowTypeAlreadyExistsException",
        "ActivityTypeAlreadyExistsException",
    }
)
