# worker.py — Defines what each worker does.
#
# Worker process implementation.

import os
from collections import defaultdict

from baseline.mapper import execute_map
from baseline.reducer import execute_reduce

from framework.graph_cache import WorkerGraphCache

from framework.communication import (
    TASK_PING,
    TASK_SQUARE,
    TASK_STOP,
    TASK_MAP,
    TASK_REDUCE,
    TASK_CACHE_GRAPH,
    TASK_MAP_CACHED,
    TASK_CLEAR_CACHE,
    TASK_CACHE_RECORDS,
    TASK_MAP_CACHED_RECORDS,
    RESULT_SUCCESS,
    RESULT_ERROR,
    RESULT_STOPPED,
    make_result,
)


def combine(operation, pairs):
    # Combiner (paper section 4.3): merge the values for each key with the reduce function before they
    # leave this worker, so it sends at most one pair per key instead of one per map output.

    groups = defaultdict(list)

    for key, value in pairs:
        groups[key].append(value)

    return [
        execute_reduce(operation, key, values)
        for key, values in groups.items()
    ]


def worker_main(worker_id, task_queue, result_queue):
    """Process tasks until a STOP message is received."""

    pid = os.getpid()

    print(
        f"[Worker {worker_id}] Started with PID {pid}",
        flush=True,
    )

    # Graph topology persists across cached MapReduce tasks.
    graph_cache = WorkerGraphCache()

    # Input records that are mapped again every iteration, such as k-means points.
    cached_records = []

    while True:
        task = task_queue.get()

        task_id = task["task_id"]
        task_type = task["type"]
        payload = task["payload"]

        if task_type == TASK_STOP:
            result_queue.put(
                make_result(
                    task_id,
                    worker_id,
                    pid,
                    RESULT_STOPPED,
                )
            )

            print(
                f"[Worker {worker_id}] Stopping",
                flush=True,
            )
            break

        try:
            # ------------------------------------------
            # BASIC WORKER OPERATIONS
            # ------------------------------------------

            if task_type == TASK_PING:
                value = "PONG"

            elif task_type == TASK_SQUARE:
                if type(payload) not in (int, float):
                    raise ValueError(
                        "SQUARE requires a number"
                    )

                value = payload * payload

            # ------------------------------------------
            # BASELINE MAPREDUCE
            # ------------------------------------------

            elif task_type == TASK_MAP:
                operation = payload["operation"]
                records = payload["records"]

                value = []
                for input_key, input_value in records:
                    value.extend(
                        execute_map(
                            operation,
                            input_key,
                            input_value,
                        )
                    )

                value = combine(payload["combiner"], value)

            elif task_type == TASK_REDUCE:
                operation = payload["operation"]
                groups = payload["groups"]

                value = []
                for key, values in groups.items():
                    value.append(
                        execute_reduce(
                            operation,
                            key,
                            values,
                        )
                    )

            # ------------------------------------------
            # WORKER GRAPH CACHING
            # ------------------------------------------

            elif task_type == TASK_CACHE_GRAPH:
                partition = payload["graph_partition"]

                cached_nodes = graph_cache.load(
                    partition
                )

                value = {
                    "cached_nodes": cached_nodes,
                }

            elif task_type == TASK_MAP_CACHED:
                operation = payload["operation"]
                ranks = payload["ranks"]

                value = []
                for node, rank in ranks.items():
                    value.extend(
                        graph_cache.map_cached(
                            operation=operation,
                            node=node,
                            rank=rank,
                        )
                    )

                value = combine(payload["combiner"], value)

            elif task_type == TASK_CLEAR_CACHE:
                graph_cache.clear()

                value = {
                    "cached_nodes": graph_cache.size(),
                }

            # ------------------------------------------
            # WORKER RECORD CACHING
            # ------------------------------------------

            elif task_type == TASK_CACHE_RECORDS:
                cached_records = list(payload["records"])

                value = {
                    "cached_records": len(cached_records),
                }

            elif task_type == TASK_MAP_CACHED_RECORDS:
                # Every cached record's value is paired with the broadcast value, the only input that changes.
                operation = payload["operation"]
                broadcast = payload["broadcast"]

                value = []
                for input_key, input_value in cached_records:
                    value.extend(
                        execute_map(
                            operation,
                            input_key,
                            (input_value, broadcast),
                        )
                    )

                value = combine(payload["combiner"], value)

            else:
                raise ValueError(
                    f"Unknown task type: {task_type}"
                )

            result = make_result(
                task_id,
                worker_id,
                pid,
                RESULT_SUCCESS,
                value=value,
            )

        except Exception as exc:
            result = make_result(
                task_id,
                worker_id,
                pid,
                RESULT_ERROR,
                error=str(exc),
            )

        result_queue.put(result)
