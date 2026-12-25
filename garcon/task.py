"""

Task
====

Tasks are small discrete applications that are meant to perform a defined
action within an activity. An activity can have more than one task, they can
run in series or in parallel.

Tasks can add values to the context by returning a dictionary that contains
the informations to add (useful if you need to pass information from one
task in an activity, to another activity's task.)

Note:
    If you need a task runner that is not covered by the two scenarios below,
    you may need to just have a main task, and have this task split the work
    the way you want.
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
        """Decorate ``fn`` with the timeout/heartbeat settings.

        Args:
            fn (callable): the task function.

        Return:
            TaskFn: the decorated function.
        """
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

    Return:
        Callable: a decorator that marks the task with the timeout
        (and heartbeat, if given).
    """

    def wrapper(fn: TaskFn) -> TaskFn:
        """Decorate ``fn`` with the timeout (and heartbeat).

        Args:
            fn (callable): the task function.

        Return:
            TaskFn: the decorated function.
        """
        _decorate(fn, "timeout", time)
        if heartbeat:
            _decorate(fn, "heartbeat", heartbeat)
        return fn

    return wrapper


def list(fn: TaskFn) -> TaskFn:
    """Wrapper for a callable to define a task generator.

    Generators are used to check values in the context and schedule different
    tasks based on it. Note: depending on the tasks returned by the generator,
    the timout values will be calculated differently.

    Args:
        fn (callable): The function to mark as a task generator.

    For instance::

        @task.list
        def create_client(context):
            yield create_user.fill(
                username='context.username',
                email='context.email')
            if context.get('context.credit_card'):
                yield create_credit_card.fill(
                    username='context.username',
                    credit_card='context.credit_card')
            yield send_email.fill(email='context.email')

    Return:
        TaskFn: the decorated function, marked as a task generator.
    """
    _decorate(fn, key="list", value=True)
    contextify(fn)
    return fn


def is_task_list(fn: Any) -> bool:
    """Check if a function is a task list.

    Args:
        fn (callable): The function to check.

    Return:
        bool: if a function is a task list.
    """
    return bool(getattr(fn, "__garcon__", {}).get("list"))


def _decorate(fn: Any, key: str | None = None, value: Any = None) -> None:
    """Add the garcon property to the function.

    Args:
        fn (callable): The function to alter.
        key (str): The key to set (optional.)
        value: The value to set (optional.)
    """
    if not hasattr(fn, "__garcon__"):
        fn.__garcon__ = dict()
    if key:
        fn.__garcon__.update({key: value})


def _link_decorator(source_fn: Any, dest_fn: Any) -> None:
    """Link the garcon decorator values between two methods.

    If the destination method already have a value on `__garcon__`, we get it
    and merge it with the other one (so no values are lost.)

    Args:
        source_fn (callable): The method that contains `__garcon__`.
        dest_fn (callable): The method that receives the decorator.
    """
    source_values = copy.deepcopy(getattr(source_fn, "__garcon__", dict()))
    if hasattr(dest_fn, "__garcon__"):
        source_values.update(dest_fn.__garcon__)
    dest_fn.__garcon__ = source_values


def contextify(fn: TaskFn) -> TaskFn:
    """Decorator to take values from the context and apply them to fn.

    The goal of this decorator is to allow methods to be called with different
    values from the same context. For instance: if you need to increase the
    throughtput of two different dynamodb tables, you will need to pass a
    table name, table index, and the new throughtput.

    If you have more than one table, it gets difficult to manage. With this
    decorator, it's a little easier::

        @contextify
        def increase_dynamodb_throughtput(
                activity, context, table_name=None, table_index=None,
                table_throughtput=None):
            print(table_name)
        activity_task = increase_dynamodb_throughtput.fill(
            table_name='dynamodb.table_name1',
            table_index='dynamodb.table_index1',
            table_throughtput='dynamodb.table_throughtput1')
        context = dict(
            'dynamodb.table_name1': 'table_name',
            'dynamodb.table_index1': 'index',
            'dynamodb.table_throughtput1': 'throughtput1')
        activity_task(..., context) # shows table_name

    Args:
        fn (callable): The function to contextify.

    Return:
        TaskFn: the decorated function, which resolves its arguments
        from the context when called.
    """

    def fill(namespace: str | None = None, **requirements: Any) -> Callable[..., Any]:
        """Return a wrapper resolving ``requirements`` from the context.

        Args:
            namespace (str): prefix applied to the returned result keys.
            **requirements: mapping of argument name to context key.

        Return:
            Callable: a wrapper that fills arguments from the context.
        """
        parsed = {
            key: param.parametrize(current_param)
            for key, current_param in requirements.items()
        }

        def wrapper(context: dict[str, Any], **kwargs: Any) -> Any:
            """Fill requirements from ``context`` and call the task.

            Args:
                context (dict): the current context.
                **kwargs: additional arguments.

            Return:
                The task result, namespaced if a namespace was given.
            """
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

    The task list is a mix of tasks and generators. The task generators are
    consuming the context and spawning new tasks. This method flattens
    everything into one list.

    Args:
        callables (list): list of callables (including tasks and generators.)
        context (dict): the current context, passed to task generators.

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
    """Fill a function call from values from the context to the variable.

    Args:
        fn (callable): the function to call.
        requirements (dict): the requirements. The key represent the variable
            name and the value represents where the value is in the context.
        activity: the current activity worker.
        context (dict): the current context.

    Return:
        dict: The arguments to call the method with.
    """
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
    """Namespace the response by prefixing keys.

    This method takes the keys in the map and add a prefix to all the keys
    (the namespace)::

        resp = dict(key='value', index='storage')
        namespace_result(resp, 'namespace')
        # Returns: {'namespace.index': 'storage', 'namespace.key': 'value'}

    Args:
        dictionary (dict): The dictionary to update.
        namespace (str): The prefix to add to each key.

    Return:
        dict: the updated dictionary
    """
    if not namespace:
        return dictionary
    return {(namespace + "." + key): value for key, value in dictionary.items()}
