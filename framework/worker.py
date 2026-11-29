# framework/worker.py
#
# Worker process implementation.

import os

from baseline.mapper import execute_map
from baseline.reducer import execute_reduce
from extensions.all_reduce import validate_number
from framework.communication import (
    TASK_PING,
    TASK_SQUARE,
    TASK_STOP,
    TASK_MAP,
    TASK_REDUCE,
    TASK_CACHE_GRAPH,
    TASK_MAP_CACHED,
    TASK_ALLREDUCE_CONTRIBUTE,
    TASK_ALLREDUCE_BROADCAST,
    TASK_ALLREDUCE_GET,
    RESULT_SUCCESS,
    RESULT_ERROR,
    RESULT_STOPPED,
    make_result,
)


def worker_main(worker_id, task_queue, result_queue):
    # Process tasks until a STOP message is received.
    pid = os.getpid()

    print(
        f"[Worker {worker_id}] Started with PID {pid}",
        flush=True,
    )
    # The adjacency lists of the nodes this worker owns persist across tasks.
    graph = {}
    # Latest global All-Reduce results stored by this worker.
    allreduce_result = None
    allreduce_round = None

    while (True):
        task = task_queue.get()
        task_type = task["type"]
        payload = task["payload"]

        if (task_type == TASK_STOP):
            result_queue.put(make_result(task["task_id"], worker_id, pid, RESULT_STOPPED))
            break

        try:
            # ------------------------------------------
            # BASIC WORKER OPERATIONS
            # ------------------------------------------
            if (task_type == TASK_PING):
                value = "PONG"

            elif (task_type == TASK_SQUARE):
                value = payload * payload

            # ------------------------------------------
            # BASELINE MAPREDUCE
            # ------------------------------------------
            elif (task_type == TASK_MAP):
                value = []
                for (record) in payload["records"]:
                    value.extend(execute_map(payload["operation"], record))

            elif (task_type == TASK_REDUCE):
                value = []
                for (key, values) in payload["groups"].items():
                    value.append(execute_reduce(payload["operation"], key, values))

            # ------------------------------------------
            # WORKER GRAPH CACHING
            # ------------------------------------------
            elif (task_type == TASK_CACHE_GRAPH):
                graph = payload
                value = len(graph)

            elif (task_type == TASK_MAP_CACHED):
                value = []
                for (node, rank) in payload["ranks"].items():
                    value.extend(execute_map(payload["operation"], (node, graph[node], rank)))

            # ------------------------------------------
            # ALL-REDUCE CONTRIBUTION
            # ------------------------------------------
            elif (task_type == TASK_ALLREDUCE_CONTRIBUTE):
                allreduce_result = None
                allreduce_round = None
                value = validate_number(payload["value"])

            # ------------------------------------------
            # ALL-REDUCE BROADCAST
            # ------------------------------------------
            elif (task_type == TASK_ALLREDUCE_BROADCAST):
                allreduce_result = validate_number(payload["value"])
                allreduce_round = payload["round_id"]
                value = {"round_id": allreduce_round, "global_result": allreduce_result}

            # ------------------------------------------
            # RETRIEVE BROADCAST RESULT
            # ------------------------------------------
            elif (task_type == TASK_ALLREDUCE_GET):
                if ((allreduce_result is None) or (payload["round_id"] != allreduce_round)):
                    raise RuntimeError("No All-Reduce result for this round")
                value = {"round_id": allreduce_round, "global_result": allreduce_result}

            else:
                raise ValueError(f"Unknown task type: {task_type}")

            result = make_result(task["task_id"], worker_id, pid, RESULT_SUCCESS, value=value)

        except Exception as exc:
            result = make_result(task["task_id"], worker_id, pid, RESULT_ERROR, error=repr(exc))

        result_queue.put(result)
