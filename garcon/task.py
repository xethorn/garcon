"""

Task
====

Tasks are small discrete applications that are meant to perform a defined
action within an activity. An activity can have more than one task, they can
run in series or in parallel.
"""

import copy
from collections.abc import Callable, Iterable, Iterator
from functools import update_wrapper
from types import FunctionType
from typing import Any, TypedDict, cast

from garcon import param


class GarconMeta(TypedDict, total=False):
    """The ``__garcon__`` attribute attached to decorated tasks."""

    timeout: int
    heartbeat: int
    list: bool
    requirements: list[str]


TaskFn = Callable[..., Any]


def decorate(
    timeout: int | None = None,
    heartbeat: int | None = None,
    enable_contextify: bool = True,
) -> Callable[[TaskFn], TaskFn]:
    """Generic task decorator for tasks.

    Args:
        timeout (int): The timeout of the task (see timeout).
        heartbeat (int): The heartbeat timeout.
        enable_contextify (bool): If the task can be contextified.
    Return:
        callable: The wrapper.
    """

    def wrapper(fn: TaskFn) -> TaskFn:
        if timeout:
            _decorate(fn, "timeout", timeout)
        if heartbeat or timeout:
            _decorate(fn, "heartbeat", heartbeat or timeout)
        if enable_contextify:
            contextify(fn)
        return fn

    return wrapper


def timeout(time: int, heartbeat: int | None = None) -> Callable[[TaskFn], TaskFn]:
    """Wrapper for a task to define its timeout.

    Args:
        time (int): the timeout in seconds
        heartbeat (int): the heartbeat timeout (in seconds too.)
    """

    def wrapper(fn: TaskFn) -> TaskFn:
        _decorate(fn, "timeout", time)
        if heartbeat:
            _decorate(fn, "heartbeat", heartbeat)
        return fn

    return wrapper


def list(fn: TaskFn) -> TaskFn:
    """Wrapper for a callable to define a task generator."""
    _decorate(fn, key="list", value=True)
    contextify(fn)
    return fn


def is_task_list(fn: Any) -> bool:
    """Check if a function is a task list."""
    return bool(getattr(fn, "__garcon__", {}).get("list"))


def _decorate(fn: Any, key: str | None = None, value: Any = None) -> None:
    """Add the garcon property to the function."""
    if not hasattr(fn, "__garcon__"):
        fn.__garcon__ = dict()
    if key:
        fn.__garcon__.update({key: value})


def _link_decorator(source_fn: Any, dest_fn: Any) -> None:
    """Link the garcon decorator values between two methods."""
    source_values = copy.deepcopy(getattr(source_fn, "__garcon__", dict()))
    if hasattr(dest_fn, "__garcon__"):
        source_values.update(dest_fn.__garcon__)
    dest_fn.__garcon__ = source_values


def contextify(fn: TaskFn) -> TaskFn:
    """Decorator to take values from the context and apply them to fn."""

    def fill(namespace: str | None = None, **requirements: Any) -> Callable[..., Any]:
        parsed = {
            key: param.parametrize(current_param)
            for key, current_param in requirements.items()
        }

        def wrapper(context: dict[str, Any], **kwargs: Any) -> Any:
            kwargs.update(
                fill_function_call(
                    cast("FunctionType", fn), parsed, kwargs.get("activity"), context
                )
            )
            response = fn(**kwargs)
            if not response or not namespace:
                return response
            return namespace_result(response, namespace)

        update_wrapper(wrapper, fn)
        _link_decorator(fn, wrapper)
        _decorate(wrapper, "requirements", param.get_all_requirements(parsed.values()))
        return wrapper

    fn.fill = fill  # type: ignore[attr-defined]
    return fn


def flatten(
    callables: Iterable[TaskFn], context: dict[str, Any] | None = None
) -> Iterator[TaskFn]:
    """Flatten the tasks.

    Yield:
        callable: one of the task.
    """
    for task in callables:
        if is_task_list(task):
            yield from cast("Iterator[TaskFn]", task(context))
            continue
        yield task


def fill_function_call(
    fn: FunctionType,
    requirements: dict[str, param.BaseParam],
    activity: Any,
    context: dict[str, Any],
) -> dict[str, Any]:
    """Fill a function call from values from the context to the variable."""
    function_arguments = fn.__code__.co_varnames[: fn.__code__.co_argcount]
    kwargs: dict[str, Any] = {}
    for argument in function_arguments:
        value: Any = None
        if argument == "context":
            raise Exception(
                "Data used from the context should be explicit. A task should"
                " not randomly access information from the context."
            )
        elif argument == "activity":
            value = activity
        else:
            current = requirements.get(argument)
            if current:
                value = current.get_data(context)
        kwargs.update({argument: value})
    return kwargs


def namespace_result(dictionary: dict[str, Any], namespace: str) -> dict[str, Any]:
    """Namespace the response by prefixing keys."""
    if not namespace:
        return dictionary
    return {(namespace + "." + key): value for key, value in dictionary.items()}
