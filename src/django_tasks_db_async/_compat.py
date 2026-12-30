"""Compatibility imports for the supported Python and Django versions."""

import sys

import django

if django.VERSION >= (6, 0):
    from django.tasks import task
else:
    # Same API as django.tasks, but unrelated types.
    from django_tasks import task  # type: ignore[no-redef]

if sys.version_info < (3, 11):
    from taskgroup import Runner, TaskGroup
else:
    from asyncio import Runner, TaskGroup

if sys.version_info < (3, 12):
    from typing_extensions import override
else:
    from typing import override

__all__ = [
    "Runner",
    "TaskGroup",
    "override",
    "task",
]
