"""
Utils
=====

"""

import hashlib
import json
from typing import Any


def create_dictionary_key(dictionary: dict[str, Any]) -> str:
    """Create a key that represents the content of the dictionary.

    The dictionary is serialised canonically (sorted keys, JSON types
    preserved) before hashing, so ``{'a': 1}`` and ``{'a': '1'}`` — or
    values containing the old ``';'`` separator — cannot collide.

    Args:
        dictionary (dict): the dictionary to use.
    Return:
        str: the key that represents the content of the dictionary.
    """

    if not isinstance(dictionary, dict):
        raise TypeError("The value passed should be a dictionary.")

    if not dictionary:
        raise ValueError("The dictionary cannot be empty.")

    canonical = json.dumps(
        dictionary, sort_keys=True, separators=(",", ":"), default=str
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def non_throttle_error(exception: Any) -> bool:
    """Determine whether an exception was a throttle or a different error.

    Used as the ``giveup`` predicate for backoff: returning ``True`` stops
    retrying, so non-throttle errors are not retried.

    Args:
        exception: botocore.exceptions.ClientError instance.
    Return:
        bool: True if the exception was not a throttle, False if it was.
    """

    response = getattr(exception, "response", None) or {}
    return bool(response.get("Error", {}).get("Code") != "ThrottlingException")


def throttle_backoff_handler(details: dict[str, Any]) -> None:
    """Callback to be used when a throttle backoff is invoked.

    For more details see: https://github.com/litl/backoff/#event-handlers

    Args:
        details (dict): Details of the backoff invocation. Valid keys
            include:
                target: reference to the function or method being invoked.
                args: positional arguments to func.
                kwargs: keyword arguments to func.
                tries: number of invocation tries so far.
                wait: seconds to wait (on_backoff handler only).
                value: value triggering backoff (on_predicate decorator only).
    """

    activity = details["args"][0]
    activity.logger.info(
        "Throttle Exception occurred on try {}. Sleeping for {} seconds".format(
            details["tries"], details["wait"]
        )
    )
