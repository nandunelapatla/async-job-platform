"""The work itself. Add a job type by writing a function and listing it in JOB_TYPES.

Each function takes (payload, attempt) and returns a dict. A crash can cause a job
to run again, so any outside side effect must be safe to repeat.
"""
import time

MAX_SLEEP_SECONDS = 10  # a batch of 5 must fit inside the 60s Lambda timeout


class PermanentError(Exception):
    """Retrying cannot help, so the job goes straight to the dead-letter queue."""


class TemporaryError(Exception):
    """Worth retrying after a delay."""


def _number(payload: dict, name: str, default, low, high):
    value = payload.get(name, default)
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not low <= value <= high:
        raise PermanentError(f"'{name}' must be a number from {low} to {high}")
    return value


def word_count(payload: dict, attempt: int) -> dict:
    text = payload.get("text")
    if not isinstance(text, str):
        raise PermanentError("'text' must be a string")
    words = text.split()
    return {"words": len(words), "uniqueWords": len({w.lower() for w in words})}


def slow_report(payload: dict, attempt: int) -> dict:
    """Stands in for long-running work."""
    seconds = _number(payload, "seconds", 2, 0, MAX_SLEEP_SECONDS)
    time.sleep(seconds)
    return {"sleptSeconds": seconds}


def flaky(payload: dict, attempt: int) -> dict:
    """Fails a set number of times, then succeeds."""
    fail_times = _number(payload, "failTimes", 1, 0, 100)
    if attempt <= fail_times:
        raise TemporaryError(f"simulated temporary failure on attempt {attempt}")
    return {"succeededOnAttempt": attempt}


def always_fail(payload: dict, attempt: int) -> dict:
    raise PermanentError("simulated permanent failure")


JOB_TYPES = {
    "word_count": word_count,
    "slow_report": slow_report,
    "flaky": flaky,
    "always_fail": always_fail,
}
