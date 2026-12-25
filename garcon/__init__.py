"""Garcon — a lightweight library for AWS SWF."""

try:
    from importlib.metadata import version as _metadata_version

    __version__ = _metadata_version("garcon")
except Exception:  # not installed (e.g. running from a source checkout)
    __version__ = "0.0.0+unknown"

from garcon import activity, context, decider, event, log, param, runner, task

__all__ = [
    "activity",
    "context",
    "decider",
    "event",
    "log",
    "param",
    "runner",
    "task",
    "__version__",
]
