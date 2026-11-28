# This module implements the aggregation algorithms independently of multiprocessing so that they can be tested separately.

# extensions/all_reduce.py - Implements All-Reduce aggregation algorithms for distributed computing.

# Supported Global reduction operations.

import math
from numbers import Real

SUPPORTED_OPERATIONS = (
    "sum",
    "min",
    "max",
    "mean",
)


def validate_number(value):
    """
    Accept finite real numbers, excluding booleans.

    Reject NaN, infinity, strings, and complex values.
    """
    if isinstance(value, bool) or not isinstance(value, Real):
        raise ValueError("All-Reduce requires real numeric values")

    try:
        finite = math.isfinite(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError("All-Reduce requires finite numbers")

    if not finite:
        raise ValueError("All-Reduce requires finite numbers")

    return value


def validate_operation(operation):
    """Validate and normalize a reduction operation."""
    if not isinstance(operation, str):
        raise ValueError("Operation must be a string")

    operation = operation.lower().strip()

    if operation not in SUPPORTED_OPERATIONS:
        raise ValueError(
            f"Unsupported All-Reduce operation: {operation}"
        )

    return operation


def reduce_values(values, operation="sum"):
    """
    Combine numeric worker contributions.

    Supported operations:
        sum  - sum of all values
        min  - minimum value
        max  - maximum value
        mean - arithmetic mean
    """
    operation = validate_operation(operation)

    if isinstance(values, (str, bytes)):
        raise ValueError("Values must be a numeric collection")

    try:
        values = list(values)
    except TypeError as exc:
        raise ValueError(
            "Values must be an iterable"
        ) from exc

    if not values:
        raise ValueError(
            "All-Reduce requires at least one value"
        )

    for value in values:
        validate_number(value)

    if operation == "sum":
        result = math.fsum(values)

    elif operation == "min":
        result = min(values)

    elif operation == "max":
        result = max(values)

    else:
        result = math.fsum(values) / len(values)

    validate_number(result)
    return result


def all_reduce(values, operation="sum"):
    """
    Pure reference implementation of All-Reduce.

    Return the global aggregate and one identical result
    for each participant.

    The multiprocessing implementation is in Master.
    """
    values = list(values)
    result = reduce_values(values, operation)

    return {
        "result": result,
        "worker_results": [result for _ in values],
    }
