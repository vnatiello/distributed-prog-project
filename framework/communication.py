# framework/communication.py
#
# Messages sent between the master and the workers

# Basic worker tasks
TASK_PING = "PING" # Used to verify communication between the master and a worker
TASK_SQUARE = "SQUARE"
TASK_STOP = "STOP"

# Traditional MapReduce tasks.
TASK_MAP = "MAP"
TASK_REDUCE = "REDUCE"

# Worker-local graph caching tasks.
TASK_CACHE_GRAPH = "CACHE_GRAPH"
TASK_MAP_CACHED = "MAP_CACHED"
TASK_CLEAR_CACHE = "CLEAR_CACHE"

# Worker-local caching of input records that every iteration maps again.
TASK_CACHE_RECORDS = "CACHE_RECORDS"
TASK_MAP_CACHED_RECORDS = "MAP_CACHED_RECORDS"

# Worker result statuses.
RESULT_SUCCESS = "SUCCESS"
RESULT_ERROR = "ERROR"
RESULT_STOPPED = "STOPPED"


def make_task(task_id, task_type, payload=None):
    return {
        "task_id": task_id,
        "type": task_type,
        "payload": payload,
    }


def make_result(task_id, worker_id, pid, status, value=None, error=None):
    return {
        "task_id": task_id,
        "worker_id": worker_id,
        "pid": pid,
        "status": status,
        "value": value,
        "error": error,
    }
