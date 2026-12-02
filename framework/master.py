# framework/master.py
#
# Creates workers and coordinates tasks.

import os
import pickle
import queue
import multiprocessing as mp
from collections import defaultdict

from framework.communication import (
    TASK_PING,
    TASK_SQUARE,
    TASK_STOP,
    TASK_MAP,
    TASK_REDUCE,
    TASK_MAP_CACHED,
    TASK_CACHE_GRAPH,
    TASK_CLEAR_CACHE,
    TASK_CACHE_RECORDS,
    TASK_MAP_CACHED_RECORDS,
    RESULT_SUCCESS,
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
        self.count_bytes = count_bytes
        self.reset_stats()

    def start(self):
        if (self.started):
            raise RuntimeError("Master already started")

        self.started = True

        for worker_id in range(1, self.num_workers + 1):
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
        print(f"[Master] Started {self.num_workers} workers")

    def submit(self, worker_id, task_type, payload=None):
        if (not self.started):
            raise RuntimeError("Start the master first")

        task_id = self.next_task_id
        self.next_task_id += 1
        task = make_task(task_id, task_type, payload)

        self.task_queues[worker_id - 1].put(task)

        self.stats["messages_sent"] += 1
        if (self.count_bytes):
            self.stats["bytes_sent"] += len(pickle.dumps(task))

        return task_id

    def collect(self, expected_task_ids):
        expected = set(expected_task_ids)
        results = {}

        while (len(results) < len(expected)):
            try:
                result = self.result_queue.get(timeout=self.timeout)

            except queue.Empty:
                raise TimeoutError("Timed out waiting for worker results")

            task_id = result["task_id"]

            if (task_id not in expected):
                raise RuntimeError(f"Unexpected result for task {task_id}")

            results[task_id] = result
            self.stats["messages_received"] += 1
            if (self.count_bytes):
                self.stats["bytes_received"] += len(pickle.dumps(result))

        return [results[task_id] for task_id in expected_task_ids]

    def reset_stats(self):
        self.stats = {
            "messages_sent": 0,
            "messages_received": 0,
            "bytes_sent": 0,
            "bytes_received": 0,
        }

    def take_stats(self):
        stats = self.stats
        self.reset_stats()

        return stats

    def initialize_graph_cache(self, graph):
        partitions = {worker_id: {} for worker_id in range(1, self.num_workers + 1)}
        task_ids = []

        # Split the nodes between the workers
        for index, (node, neighbors) in enumerate(graph.items()):
            worker_id = (index % self.num_workers) + 1
            partitions[worker_id][node] = list(neighbors)

        for worker_id, partition in partitions.items():
            task_id = self.submit(worker_id, TASK_CACHE_GRAPH, {"graph_partition": partition})

            task_ids.append(task_id)

        results = self.collect(task_ids)

        for result in results:
            if (result["status"] != RESULT_SUCCESS):
                raise RuntimeError(f"Graph cache initialization failed: {result.get('error')}")

        return {
            "partitions": partitions,
            "worker_results": results,
        }

    def clear_graph_cache(self):
        task_ids = []

        for worker_id in range(1, self.num_workers + 1):
            task_ids.append(self.submit(worker_id, TASK_CLEAR_CACHE))

        results = self.collect(task_ids)

        for result in results:
            if (result["status"] != RESULT_SUCCESS):
                raise RuntimeError(f"Graph cache clearing failed: {result.get('error')}")

        return results

    def split_input(self, input_data):
        records = list(input_data)

        # Split the input into one chunk per worker
        size, extra = divmod(len(records), self.num_workers)
        splits = []
        start = 0

        for worker_index in range(self.num_workers):
            end = start + size + (1 if worker_index < extra else 0)
            splits.append(records[start:end])
            start = end

        return splits

    def run_reduce_phase(self, intermediate_pairs, reduce_operation):
        reduce_task_ids = []

        # Group the intermediate values by key
        grouped_data = defaultdict(list)

        for key, value in intermediate_pairs:
            grouped_data[key].append(value)

        # Split the keys between the workers and send out REDUCE tasks
        worker_groups = [{} for _ in range(self.num_workers)]

        for index, (key, values) in enumerate(grouped_data.items()):
            worker_groups[index % self.num_workers][key] = values

        for worker_id, groups in enumerate(worker_groups, start=1):
            task_id = self.submit(worker_id, TASK_REDUCE, {"operation": reduce_operation, "groups": groups})

            reduce_task_ids.append(task_id)

        reduce_results = self.collect(reduce_task_ids)
        final_output = {}

        for result in reduce_results:
            if (result["status"] != RESULT_SUCCESS):
                raise RuntimeError(f"Reduce task failed: {result}")

            for key, value in result["value"]:
                final_output[key] = value

        return final_output

    def run_mapreduce(self, input_data, map_operation, reduce_operation):
        map_task_ids = []
        intermediate_pairs = []

        # Send each worker a MAP task for its split of the input
        for worker_id, split in enumerate(self.split_input(input_data), start=1):
            task_id = self.submit(
                worker_id,
                TASK_MAP,
                {"operation": map_operation, "records": split, "combiner": reduce_operation},
            )

            map_task_ids.append(task_id)

        map_results = self.collect(map_task_ids)

        for result in map_results:
            if (result["status"] != RESULT_SUCCESS):
                raise RuntimeError(f"Map task failed: {result}")

            intermediate_pairs.extend(result["value"])

        return self.run_reduce_phase(intermediate_pairs, reduce_operation)

    def run_cached_mapreduce(self, graph, ranks, map_operation="pagerank_cached", reduce_operation="pagerank_cached"):
        worker_ranks = [{} for _ in range(self.num_workers)]
        map_task_ids = []
        intermediate_pairs = []

        # Each worker only needs the current ranks of the nodes it has cached
        for index, node in enumerate(graph):
            worker_ranks[index % self.num_workers][node] = ranks[node]

        for worker_id, partition_ranks in enumerate(worker_ranks, start=1):
            task_id = self.submit(
                worker_id,
                TASK_MAP_CACHED,
                {"operation": map_operation, "ranks": partition_ranks, "combiner": reduce_operation},
            )

            map_task_ids.append(task_id)

        map_results = self.collect(map_task_ids)

        for result in map_results:
            if (result["status"] != RESULT_SUCCESS):
                raise RuntimeError(f"Cached Map task failed: {result}")

            intermediate_pairs.extend(result["value"])

        return self.run_reduce_phase(intermediate_pairs, reduce_operation)

    def initialize_record_cache(self, input_data):
        task_ids = []

        # Send each worker its split of the input
        for worker_id, split in enumerate(self.split_input(input_data), start=1):
            task_id = self.submit(worker_id, TASK_CACHE_RECORDS, {"records": split})

            task_ids.append(task_id)

        results = self.collect(task_ids)

        for result in results:
            if (result["status"] != RESULT_SUCCESS):
                raise RuntimeError(f"Record cache initialization failed: {result.get('error')}")

        return results

    def run_cached_records_mapreduce(self, broadcast, map_operation, reduce_operation):
        map_task_ids = []

        # Each worker runs another MAP task on its cached records with the new broadcast value
        for worker_id in range(1, self.num_workers + 1):
            task_id = self.submit(
                worker_id,
                TASK_MAP_CACHED_RECORDS,
                {"operation": map_operation, "broadcast": broadcast, "combiner": reduce_operation},
            )

            map_task_ids.append(task_id)

        map_results = self.collect(map_task_ids)
        intermediate_pairs = []

        for result in map_results:
            if (result["status"] != RESULT_SUCCESS):
                raise RuntimeError(f"Cached Map task failed: {result}")

            intermediate_pairs.extend(result["value"])

        return self.run_reduce_phase(intermediate_pairs, reduce_operation)

    def run_demo(self):
        task_ids = []

        # Send a PING and a SQUARE task to every worker
        for worker_id in range(1, self.num_workers + 1):
            task_ids.append(self.submit(worker_id, TASK_PING))

            task_ids.append(self.submit(worker_id, TASK_SQUARE, worker_id))

        results = self.collect(task_ids)

        for result in results:
            if (result["status"] != RESULT_SUCCESS):
                raise RuntimeError(f"Worker task failed: {result}")

        return results

    def shutdown(self):
        stop_ids = []

        # First check if we've even started
        if (not self.started):
            return

        try:
            for worker_id in range(1, self.num_workers + 1):
                stop_ids.append(self.submit(worker_id, TASK_STOP))

            self.collect(stop_ids)

        finally:
            for process in self.workers:
                process.join(timeout=self.timeout)

                if (process.is_alive()):
                    process.terminate()
                    process.join()

            for task_queue in self.task_queues:
                task_queue.close()
                task_queue.join_thread()

            self.result_queue.close()
            self.result_queue.join_thread()

            self.started = False
