# framework/master.py
#
# Starts workers, hands out tasks, and collects results.

import multiprocessing as mp
import os
import pickle
import queue
from collections import defaultdict

from extensions.all_reduce import reduce_values, validate_operation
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
    RESULT_ERROR,
    make_task,
)
from framework.worker import worker_main


class Master:
    def __init__(self, num_workers=4, timeout=10, count_bytes=False):
        if (num_workers < 1):
            raise ValueError("num_workers must be positive")

        self.num_workers = num_workers
        self.timeout = timeout
        self.context = mp.get_context("spawn")
        self.result_queue = self.context.Queue()
        self.workers = []
        self.task_queues = []
        self.next_task_id = 1
        self.started = False
        self.partitions = None
        self.allreduce_round = 0
        self.last_allreduce_result = None
        self.count_bytes = count_bytes

        self.reset_stats()

    def start(self):
        # Launch independent worker processes.
        if (self.started):
            raise RuntimeError("Master already started")
        self.started = True

        for (worker_id) in range(1, self.num_workers + 1):
            task_queue = self.context.Queue()
            process = self.context.Process(
                target=worker_main,
                args=(worker_id, task_queue, self.result_queue),
                name=f"MapReduce-Worker-{worker_id}",
            )
            process.start()
            self.task_queues.append(task_queue)
            self.workers.append(process)

        print(f"[Master] PID: {os.getpid()}")
        print(
            f"[Master] Started {self.num_workers} workers"
        )

    def submit(self, worker_id, task_type, payload=None):
        # Send one task to a specific worker.
        if (not self.started):
            raise RuntimeError("Start the master first")

        task = make_task(self.next_task_id, task_type, payload)
        self.next_task_id += 1
        self.task_queues[worker_id - 1].put(task)

        self.stats["messages_sent"] += 1
        if (self.count_bytes):
            self.stats["bytes_sent"] += len(pickle.dumps(task))

        return task["task_id"]

    def collect(self, task_ids):
        # Collect and validate requested task results.
        results = {}

        while (len(results) < len(task_ids)):
            try:
                result = self.result_queue.get(timeout=self.timeout)
            except queue.Empty:
                raise TimeoutError("Timed out waiting for worker results") from None

            if (result["task_id"] not in task_ids):
                raise RuntimeError(f"Unexpected result for task {result['task_id']}")
            results[result["task_id"]] = result

            self.stats["messages_received"] += 1
            if (self.count_bytes):
                self.stats["bytes_received"] += len(pickle.dumps(result))

        for (result) in results.values():
            if (result["status"] == RESULT_ERROR):
                raise RuntimeError(
                    f"Task {result['task_id']} failed on worker {result['worker_id']}: {result['error']}"
                )

        return [results[task_id] for (task_id) in task_ids]

    def run_on_all(self, task_type, payloads):
        # Distribute payloads to all workers and store their answers.
        task_ids = [
            self.submit(worker_id, task_type, payload)
            for (worker_id, payload) in enumerate(payloads, start=1)
        ]
        return [result["value"] for (result) in self.collect(task_ids)]

    def reset_stats(self):
        self.stats = {"messages_sent": 0, "messages_received": 0, "bytes_sent": 0, "bytes_received": 0}

    def run_mapreduce(self, input_data, map_operation, reduce_operation):
        # Distribute records to the workers.
        records = list(input_data)
        size, extra = divmod(len(records), self.num_workers)
        splits = []
        start = 0
        for (worker) in range(self.num_workers):
            end = start + size + (1 if (worker < extra) else 0)
            splits.append(records[start:end])
            start = end

        payloads = [{"operation": map_operation, "records": split} for (split) in splits]
        map_outputs = self.run_on_all(TASK_MAP, payloads)

        return self.shuffle_and_reduce(map_outputs, reduce_operation)

    def shuffle_and_reduce(self, map_outputs, reduce_operation):
        # First group every value by its key.
        groups = defaultdict(list)
        for (pairs) in map_outputs:
            for (key, value) in pairs:
                groups[key].append(value)

        # Next give the keys out to the workers.
        payloads = [{"operation": reduce_operation, "groups": {}} for _ in range(self.num_workers)]
        for (index, (key, values)) in enumerate(groups.items()):
            payloads[index % self.num_workers]["groups"][key] = values

        final_output = {}
        for (pairs) in self.run_on_all(TASK_REDUCE, payloads):
            final_output.update(pairs)

        return final_output

    def partition_graph(self, graph):
        # Distribute nodes out to workers.
        partitions = [{} for _ in range(self.num_workers)]
        for (index, (node, neighbors)) in enumerate(graph.items()):
            partitions[index % self.num_workers][node] = neighbors

        return partitions

    def initialize_graph_cache(self, graph):
        # Send each worker its part of the graph once, so later iterations only send ranks.
        self.partitions = self.partition_graph(graph)
        self.run_on_all(TASK_CACHE_GRAPH, self.partitions)

        return self.partitions

    def run_cached_mapreduce(self, ranks, map_operation="pagerank", reduce_operation="pagerank"):
        # Each worker already has its nodes' links, so it only needs their current ranks.
        payloads = []
        for (partition) in self.partitions:
            partition_ranks = {node: ranks[node] for (node) in partition}
            payloads.append({"operation": map_operation, "ranks": partition_ranks})

        map_outputs = self.run_on_all(TASK_MAP_CACHED, payloads)

        return self.shuffle_and_reduce(map_outputs, reduce_operation)

    def run_all_reduce(self, values, operation="sum"):
        # Each worker contributes one value; the master combines them and broadcasts the result.
        operation = validate_operation(operation)
        if (len(values) != self.num_workers):
            raise ValueError("Exactly one value per worker is required")

        contributions = self.run_on_all(TASK_ALLREDUCE_CONTRIBUTE, [{"value": value} for (value) in values])
        global_result = reduce_values(contributions, operation)

        self.allreduce_round += 1
        self.last_allreduce_result = global_result
        broadcast = {"round_id": self.allreduce_round, "value": global_result}
        worker_results = self.collect([
            self.submit(worker_id, TASK_ALLREDUCE_BROADCAST, broadcast)
            for (worker_id) in range(1, self.num_workers + 1)
        ])

        return {
            "operation": operation,
            "result": global_result,
            "round_id": self.allreduce_round,
            "worker_results": worker_results,
        }

    def get_allreduce_results(self):
        # Query every worker for the last All-Reduce result it stored.
        if (self.allreduce_round == 0):
            raise RuntimeError("No All-Reduce round has completed")

        task_ids = [
            self.submit(worker_id, TASK_ALLREDUCE_GET, {"round_id": self.allreduce_round})
            for (worker_id) in range(1, self.num_workers + 1)
        ]

        return self.collect(task_ids)

    def run_demo(self):
        # Send every worker a PING and a SQUARE task.
        task_ids = []
        for (worker_id) in range(1, self.num_workers + 1):
            task_ids.append(self.submit(worker_id, TASK_PING))
            task_ids.append(self.submit(worker_id, TASK_SQUARE, worker_id))

        return self.collect(task_ids)

    def shutdown(self):
        if (not self.started):
            return

        try:
            stop_ids = [self.submit(worker_id, TASK_STOP) for (worker_id) in range(1, self.num_workers + 1)]
            self.collect(stop_ids)
        finally:
            for (process) in self.workers:
                process.join(timeout=self.timeout)
                if (process.is_alive()):
                    process.terminate()

            for (task_queue) in self.task_queues:
                task_queue.close()
            self.result_queue.close()
            self.started = False
