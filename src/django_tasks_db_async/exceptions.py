"""Exceptions that the package records in the task results."""


class MaxAttemptsExceededError(RuntimeError):
    """Recorded in a task that was still running after workers claimed it as many times as allowed.

    The database stores its import path, which is imported to read the errors of the task: moving or
    renaming it breaks the results already saved.
    """
