# framework/master.py
#
# Master process for coordinating MapReduce workers.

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
    RESULT_STOPPED,
    make_task,
)

from framework.worker import worker_main
from algorithms.graph_generator import validate_graph


class Master:
    def __init__(self, num_workers=4, timeout=10, count_bytes=False):
        if num_workers < 1:
            raise ValueError("num_workers must be positive")

        self.num_workers = num_workers
        self.timeout = timeout
        self.context = mp.get_context("spawn")
        self.result_queue = self.context.Queue()
        self.workers = []
        self.task_queues = []
        self.next_task_id = 1
        self.started = False

        # Measuring message sizes pickles every message a second time, so it is off unless asked for.
        self.count_bytes = count_bytes
        self.reset_stats()

    # WORKER PROCESS MANAGEMENT
    def start(self):
        """Launch independent worker processes."""

        if self.started:
            raise RuntimeError("Master already started")

        self.started = True

        for worker_id in range(1, self.num_workers + 1):
            task_queue = self.context.Queue()

            process = self.context.Process(
                target=worker_main,
                args=(
                    worker_id,
                    task_queue,
                    self.result_queue,
                ),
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

        if not self.started:
            raise RuntimeError("Start the master first")

        if not 1 <= worker_id <= self.num_workers:
            raise ValueError("Invalid worker ID")

        task_id = self.next_task_id
        self.next_task_id += 1

        task = make_task(
            task_id,
            task_type,
            payload,
        )

        self.task_queues[worker_id - 1].put(task)

        self.stats["messages_sent"] += 1
        if self.count_bytes:
            self.stats["bytes_sent"] += len(pickle.dumps(task))

        return task_id

    def collect(self, expected_task_ids):
        # Collect and validate requested task results.

        expected = set(expected_task_ids)
        results = {}

        if len(expected) != len(expected_task_ids):
            raise ValueError("Duplicate task IDs")

        while len(results) < len(expected):
            try:
                result = self.result_queue.get(
                    timeout=self.timeout
                )

            except queue.Empty as exc:
                raise TimeoutError(
                    "Timed out waiting for worker results"
                ) from exc

            task_id = result["task_id"]

            if task_id not in expected:
                raise RuntimeError(
                    f"Unexpected result for task {task_id}"
                )

            if task_id in results:
                raise RuntimeError(
                    f"Duplicate result for task {task_id}"
                )

            results[task_id] = result

            self.stats["messages_received"] += 1
            if self.count_bytes:
                self.stats["bytes_received"] += len(pickle.dumps(result))

        return [
            results[task_id]
            for task_id in expected_task_ids
        ]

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

    # GRAPH CACHE MANAGEMENT
    def partition_graph(self, graph):
        # Partition graph nodes using round-robin.

        validate_graph(graph)

        partitions = {
            worker_id: {}
            for worker_id in range(
                1, self.num_workers + 1
            )
        }

        for index, (node, neighbors) in enumerate(
            graph.items()
        ):
            worker_id = (
                index % self.num_workers
            ) + 1

            partitions[worker_id][node] = list(
                neighbors
            )

        return partitions

    def initialize_graph_cache(self, graph):
        # Distribute graph partitions to workers.

        if not self.started:
            raise RuntimeError("Start the master first")

        partitions = self.partition_graph(graph)
        task_ids = []

        for worker_id, partition in partitions.items():
            task_id = self.submit(
                worker_id=worker_id,
                task_type=TASK_CACHE_GRAPH,
                payload={
                    "graph_partition": partition,
                },
            )

            task_ids.append(task_id)

        results = self.collect(task_ids)

        for result in results:
            if result["status"] != RESULT_SUCCESS:
                raise RuntimeError(
                    "Graph cache initialization failed: "
                    f"{result.get('error')}"
                )

        return {
            "partitions": partitions,
            "worker_results": results,
        }

    def clear_graph_cache(self):
        # Clear cached topology from every worker.

        if not self.started:
            raise RuntimeError("Start the master first")

        task_ids = []

        for worker_id in range(
            1, self.num_workers + 1
        ):
            task_ids.append(
                self.submit(
                    worker_id=worker_id,
                    task_type=TASK_CLEAR_CACHE,
                    payload=None,
                )
            )

        results = self.collect(task_ids)

        for result in results:
            if result["status"] != RESULT_SUCCESS:
                raise RuntimeError(
                    "Graph cache clearing failed: "
                    f"{result.get('error')}"
                )

        return results

    # MAPREDUCE EXECUTION
    def shuffle(self, intermediate_pairs):
        # Group intermediate values by key.

        grouped = defaultdict(list)

        for key, value in intermediate_pairs:
            grouped[key].append(value)

        return dict(grouped)

    def split_input(self, input_data):
        # Give each worker one contiguous piece of the input.

        records = list(input_data)
        size, extra = divmod(len(records), self.num_workers)

        splits = []
        start = 0

        for worker_index in range(self.num_workers):
            end = start + size + (1 if worker_index < extra else 0)
            splits.append(records[start:end])
            start = end

        return splits

    def run_reduce_phase(self, intermediate_pairs, reduce_operation):
        # Shuffle the map output and give the keys out to the workers, one reduce task per worker.

        # SHUFFLE
        grouped_data = self.shuffle(
            intermediate_pairs
        )

        # REDUCE
        worker_groups = [
            {}
            for _ in range(self.num_workers)
        ]

        for index, (key, values) in enumerate(
            grouped_data.items()
        ):
            worker_groups[index % self.num_workers][key] = values

        reduce_task_ids = []

        for worker_id, groups in enumerate(
            worker_groups, start=1
        ):
            task_id = self.submit(
                worker_id,
                TASK_REDUCE,
                {
                    "operation": reduce_operation,
                    "groups": groups,
                },
            )

            reduce_task_ids.append(task_id)

        reduce_results = self.collect(
            reduce_task_ids
        )

        final_output = {}

        for result in reduce_results:
            if result["status"] != RESULT_SUCCESS:
                raise RuntimeError(
                    f"Reduce task failed: {result}"
                )

            for key, value in result["value"]:
                final_output[key] = value

        return final_output

    def run_mapreduce(
        self,
        input_data,
        map_operation,
        reduce_operation,
    ):
        # Execute one complete MapReduce job.

        if not self.started:
            raise RuntimeError("Start the master first")

        # Each worker gets one contiguous split of the input.
        map_task_ids = []

        for worker_id, split in enumerate(
            self.split_input(input_data), start=1
        ):
            task_id = self.submit(
                worker_id,
                TASK_MAP,
                {
                    "operation": map_operation,
                    "records": split,
                    "combiner": reduce_operation,
                },
            )

            map_task_ids.append(task_id)

        map_results = self.collect(map_task_ids)

        intermediate_pairs = []

        for result in map_results:
            if result["status"] != RESULT_SUCCESS:
                raise RuntimeError(
                    f"Map task failed: {result}"
                )

            intermediate_pairs.extend(
                result["value"]
            )

        return self.run_reduce_phase(
            intermediate_pairs,
            reduce_operation,
        )

    # CACHED MAPREDUCE EXECUTION
    def run_cached_mapreduce(
        self,
        graph,
        ranks,
        map_operation="pagerank_cached",
        reduce_operation="pagerank_cached",
    ):
        # Run MapReduce using worker-local graph caches.

        if not self.started:
            raise RuntimeError("Start the master first")

        validate_graph(graph)

        if set(graph) != set(ranks):
            raise ValueError(
                "Graph nodes and PageRank nodes must match"
            )

        # Each worker gets the current ranks of the nodes it has cached.
        worker_ranks = [
            {}
            for _ in range(self.num_workers)
        ]

        for index, node in enumerate(graph):
            worker_ranks[index % self.num_workers][node] = ranks[node]

        map_task_ids = []

        for worker_id, partition_ranks in enumerate(
            worker_ranks, start=1
        ):
            task_id = self.submit(
                worker_id=worker_id,
                task_type=TASK_MAP_CACHED,
                payload={
                    "operation": map_operation,
                    "ranks": partition_ranks,
                    "combiner": reduce_operation,
                },
            )

            map_task_ids.append(task_id)

        map_results = self.collect(map_task_ids)

        intermediate_pairs = []

        for result in map_results:
            if result["status"] != RESULT_SUCCESS:
                raise RuntimeError(
                    f"Cached Map task failed: {result}"
                )

            intermediate_pairs.extend(
                result["value"]
            )

        return self.run_reduce_phase(
            intermediate_pairs,
            reduce_operation,
        )

    # CACHED RECORDS MAPREDUCE EXECUTION
    def initialize_record_cache(self, input_data):
        # Send each worker its split of the input once, for jobs that map the same records every iteration.

        if not self.started:
            raise RuntimeError("Start the master first")

        task_ids = []

        for worker_id, split in enumerate(
            self.split_input(input_data), start=1
        ):
            task_id = self.submit(
                worker_id=worker_id,
                task_type=TASK_CACHE_RECORDS,
                payload={
                    "records": split,
                },
            )

            task_ids.append(task_id)

        results = self.collect(task_ids)

        for result in results:
            if result["status"] != RESULT_SUCCESS:
                raise RuntimeError(
                    "Record cache initialization failed: "
                    f"{result.get('error')}"
                )

        return results

    def run_cached_records_mapreduce(
        self,
        broadcast,
        map_operation,
        reduce_operation,
    ):
        # Each worker maps its cached records again with the new broadcast value, so only that value is sent.

        if not self.started:
            raise RuntimeError("Start the master first")

        # CACHED MAP
        map_task_ids = []

        for worker_id in range(1, self.num_workers + 1):
            task_id = self.submit(
                worker_id=worker_id,
                task_type=TASK_MAP_CACHED_RECORDS,
                payload={
                    "operation": map_operation,
                    "broadcast": broadcast,
                    "combiner": reduce_operation,
                },
            )

            map_task_ids.append(task_id)

        map_results = self.collect(map_task_ids)

        intermediate_pairs = []

        for result in map_results:
            if result["status"] != RESULT_SUCCESS:
                raise RuntimeError(
                    f"Cached Map task failed: {result}"
                )

            intermediate_pairs.extend(
                result["value"]
            )

        return self.run_reduce_phase(
            intermediate_pairs,
            reduce_operation,
        )

    # MASTER-WORKER COMMUNICATION DEMO
    def run_demo(self):
        """Send PING and SQUARE tasks to every worker."""

        if not self.started:
            raise RuntimeError("Start the master first")

        task_ids = []

        for worker_id in range(
            1, self.num_workers + 1
        ):
            task_ids.append(
                self.submit(
                    worker_id,
                    TASK_PING,
                )
            )

            task_ids.append(
                self.submit(
                    worker_id,
                    TASK_SQUARE,
                    worker_id,
                )
            )

        results = self.collect(task_ids)

        for result in results:
            if result["status"] != RESULT_SUCCESS:
                raise RuntimeError(
                    f"Worker task failed: {result}"
                )

        return results

    # WORKER SHUTDOWN
    def shutdown(self):
        """Stop workers and release process resources."""

        if not self.started:
            return

        stop_ids = []

        try:
            for worker_id in range(
                1, self.num_workers + 1
            ):
                stop_ids.append(
                    self.submit(
                        worker_id,
                        TASK_STOP,
                    )
                )

            results = self.collect(stop_ids)

            if any(
                result["status"] != RESULT_STOPPED
                for result in results
            ):
                raise RuntimeError(
                    "Invalid shutdown response"
                )

        finally:
            for process in self.workers:
                process.join(
                    timeout=self.timeout
                )

                if process.is_alive():
                    process.terminate()
                    process.join(
                        timeout=self.timeout
                    )

                if process.is_alive():
                    process.kill()
                    process.join()

            for task_queue in self.task_queues:
                task_queue.close()
                task_queue.join_thread()

            self.result_queue.close()
            self.result_queue.join_thread()

            self.started = False
