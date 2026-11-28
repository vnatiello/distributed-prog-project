
# worker.py — Defines what each worker does.

# Worker process implementation.

import os

from baseline.mapper import execute_map
from baseline.reducer import execute_reduce

from framework.graph_cache import WorkerGraphCache

from extensions.all_reduce import validate_number

from framework.communication import (
    TASK_PING,
    TASK_SQUARE,
    TASK_STOP,
    TASK_MAP,
    TASK_REDUCE,
    TASK_CACHE_GRAPH,
    TASK_MAP_CACHED,
    TASK_CLEAR_CACHE,
    TASK_ALLREDUCE_CONTRIBUTE,
    TASK_ALLREDUCE_BROADCAST,
    TASK_ALLREDUCE_GET,
    RESULT_SUCCESS,
    RESULT_ERROR,
    RESULT_STOPPED,
    make_result,
)


def worker_main(worker_id, task_queue, result_queue):
    """Process tasks until a STOP message is received."""

    pid = os.getpid()

    print(
        f"[Worker {worker_id}] Started with PID {pid}",
        flush=True,
    )

    # Graph topology persists across cached MapReduce tasks.
    graph_cache = WorkerGraphCache()

    # Latest global All-Reduce result stored by this worker.
    allreduce_result = None
    allreduce_round = None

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
                record = payload["record"]

                value = execute_map(
                    operation,
                    record,
                )

            elif task_type == TASK_REDUCE:
                operation = payload["operation"]
                key = payload["key"]
                values = payload["values"]

                value = execute_reduce(
                    operation,
                    key,
                    values,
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
                node = payload["node"]
                rank = payload["rank"]

                value = graph_cache.map_cached(
                    operation=operation,
                    node=node,
                    rank=rank,
                )

            elif task_type == TASK_CLEAR_CACHE:
                graph_cache.clear()

                value = {
                    "cached_nodes": graph_cache.size(),
                }

            # ------------------------------------------
            # STEP 7: ALL-REDUCE CONTRIBUTION
            # ------------------------------------------

            elif task_type == TASK_ALLREDUCE_CONTRIBUTE:
                local_value = payload["value"]

                validate_number(local_value)

                # A new round invalidates the old result.
                allreduce_result = None
                allreduce_round = None

                value = local_value

            # ------------------------------------------
            # STEP 7: ALL-REDUCE BROADCAST
            # ------------------------------------------

            elif task_type == TASK_ALLREDUCE_BROADCAST:
                global_value = payload["value"]
                round_id = payload["round_id"]

                validate_number(global_value)

                if type(round_id) is not int or round_id < 1:
                    raise ValueError(
                        "Invalid All-Reduce round ID"
                    )

                allreduce_result = global_value
                allreduce_round = round_id

                value = {
                    "round_id": allreduce_round,
                    "global_result": allreduce_result,
                }

            # ------------------------------------------
            # STEP 7: RETRIEVE BROADCAST RESULT
            # ------------------------------------------

            elif task_type == TASK_ALLREDUCE_GET:
                if allreduce_result is None:
                    raise RuntimeError(
                        "No All-Reduce result available"
                    )

                requested_round = payload["round_id"]

                if requested_round != allreduce_round:
                    raise RuntimeError(
                        "All-Reduce round mismatch"
                    )

                value = {
                    "round_id": allreduce_round,
                    "global_result": allreduce_result,
                }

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
