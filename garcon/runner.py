"""
Task runners
============

The task runners are responsible for running all the tasks (either in series
or in parallel). There's only one task runner per activity.

Note on ``Async``: parallel tasks all receive the *initial* context. Results
accumulated by one task are not visible to other tasks running concurrently;
they are merged into the returned result only after all tasks complete.
"""

from concurrent import futures
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from garcon.task import flatten

DEFAULT_TASK_TIMEOUT = 600  # 10 minutes.
DEFAULT_TASK_HEARTBEAT = 600  # 10 minutes


class NoRunnerRequirementsFound(Exception):
    pass


class RunnerMissing(Exception):
    pass


class BaseRunner:
    def __init__(self, *args: Any) -> None:
        self.tasks = args

    def timeout(self, context: dict[str, Any]) -> int:
        """Calculate and return the timeout for an activity."""
        timeout = 0
        for task in flatten(self.tasks, context):
            task_timeout = DEFAULT_TASK_TIMEOUT
            task_details = getattr(task, "__garcon__", None)
            if task_details:
                task_timeout = task_details.get("timeout", DEFAULT_TASK_TIMEOUT)
            timeout = timeout + task_timeout
        return timeout

    def heartbeat(self, context: dict[str, Any]) -> int:
        """Calculate and return the heartbeat for an activity."""
        heartbeat = 0
        for task in flatten(self.tasks, context):
            task_details = getattr(task, "__garcon__", None)
            task_heartbeat = DEFAULT_TASK_HEARTBEAT
            if task_details:
                task_heartbeat = task_details.get("heartbeat", DEFAULT_TASK_HEARTBEAT)
            if task_heartbeat > heartbeat:
                heartbeat = task_heartbeat
        return heartbeat

    def requirements(self, context: dict[str, Any]) -> set[str]:
        """Find all the requirements from the list of tasks and return it.

        Raise:
            NoRunnerRequirementsFound: if at least one task has no
                requirements recorded.
        """
        requirements: list[str] = []
        all_tasks = list(self.tasks) + list(flatten(self.tasks, context))
        for task in all_tasks:
            task_details = getattr(task, "__garcon__", None)
            if task_details:
                requirements += task_details.get("requirements", [])
            else:
                raise NoRunnerRequirementsFound()
        return set(requirements)

    def execute(self, activity: Any, context: dict[str, Any]) -> dict[str, Any]:
        """Execution of the tasks."""
        raise NotImplementedError()


class Sync(BaseRunner):
    def execute(self, activity: Any, context: dict[str, Any]) -> dict[str, Any]:
        result: dict[str, Any] = dict()
        for task in flatten(self.tasks, context):
            activity.heartbeat()
            task_context = dict(list(result.items()) + list(context.items()))
            resp = task(task_context, activity=activity)
            result.update(resp or dict())
        return result


class Async(BaseRunner):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.tasks = args
        self.max_workers = kwargs.get("max_workers", 3)

    def execute(self, activity: Any, context: dict[str, Any]) -> dict[str, Any]:
        result: dict[str, Any] = dict()
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            tasks = [
                executor.submit(task, context, activity=activity)
                for task in flatten(self.tasks, context)
            ]
            for future in futures.as_completed(tasks):
                activity.heartbeat()
                data = future.result()
                result.update(data or {})
        return result


class External(BaseRunner):
    def __init__(
        self, timeout: int | None = None, heartbeat: int | None = None
    ) -> None:
        """Create the External Runner.

        Args:
            timeout (int): activity timeout in seconds (mandatory)
            heartbeat (int): heartbeat timeout in seconds, if not defined, it
                will be equal to the timeout.
        """
        assert timeout, "External runner requires a timeout."
        self.timeout = lambda ctx=None: timeout  # type: ignore[method-assign, misc]
        self.heartbeat = lambda ctx=None: heartbeat or timeout  # type: ignore[method-assign, misc]
