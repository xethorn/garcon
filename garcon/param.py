"""
Param
=====

Params are values that are passed to the activities. They are either provided
by the execution context (see Param) or are statically provided at the runtime
of the activity (see StaticParam). Custom params should extend the Param class.

Note:
    Make sure the custom param class lists out all the dependencies to the
    execution context in `requirements`.
"""

from collections.abc import Iterable, Iterator
from typing import Any


class BaseParam:
    """Base Param Class.

    Provides the structure and required methods of any param class.
    """

    @property
    def requirements(self) -> Iterator[str]:
        """Return the requirements for this param."""
        return
        yield  # pragma: no cover

    def get_data(self, context: dict[str, Any]) -> Any:
        """Get the data.

        Args:
            context (dict): the context (optional) in which the data might be
                found. For Static Param this won't be necessary.
        """
        raise NotImplementedError()


class Param(BaseParam):
    def __init__(self, context_key: str) -> None:
        """Create a default param.

        Args:
            context_key (str): the context key.
        """
        self.context_key = context_key

    @property
    def requirements(self) -> Iterator[str]:
        """Return the requirements for this param."""
        yield self.context_key

    def get_data(self, context: dict[str, Any]) -> Any:
        """Get value from the context.

        Args:
            context (dict): the context in which the data might be found based
                on the key provided.

        Return:
            obj: an object from the context that corresponds to the context
                key.
        """
        return context.get(self.context_key)


class StaticParam(BaseParam):
    def __init__(self, value: Any) -> None:
        """Create a static param.

        Args:
            value: the value of the param.
        """
        self.value = value

    def get_data(self, context: dict[str, Any]) -> Any:
        """Get value from the context.

        Args:
            context (dict): execution context (not used.)
        """
        return self.value


def get_all_requirements(params: Iterable[BaseParam]) -> list[str]:
    """Get all the requirements from a list of params.

    Args:
        params (list): The list of params.
    """
    requirements: list[str] = []
    for param in params:
        requirements += list(param.requirements)
    return requirements


def parametrize(requirement: Any) -> BaseParam:
    """Parametrize a requirement.

    Args:
        requirement (*): the requirement to parametrize.
    """
    if isinstance(requirement, str):
        return Param(requirement)
    if isinstance(requirement, BaseParam):
        return requirement
    raise UnknownParamException()


class UnknownParamException(Exception):
    pass
