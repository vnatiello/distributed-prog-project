
# Creates workers and coordinates tasks.

# Master process for coordinating MapReduce workers.

import os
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
    TASK_ALLREDUCE_CONTRIBUTE,
    TASK_ALLREDUCE_BROADCAST,
    TASK_ALLREDUCE_GET,
    RESULT_SUCCESS,
    RESULT_STOPPED,
    make_task,
)

from framework.worker import worker_main
from algorithms.graph_generator import validate_graph

from extensions.all_reduce import (
    validate_number,
    validate_operation,
    reduce_values,
)


class Master:
    def __init__(self, num_workers=4, timeout=10):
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

        # Step 7: Last completed All-Reduce round.
        self.allreduce_round = 0
        self.last_allreduce_result = None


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

        return [
            results[task_id]
            for task_id in expected_task_ids
        ]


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

    def run_mapreduce(
        self,
        input_data,
        map_operation,
        reduce_operation,
    ):
        # Execute one complete MapReduce job.

        if not self.started:
            raise RuntimeError("Start the master first")

        # MAP
        map_task_ids = []

        for index, record in enumerate(input_data):
            worker_id = (
                index % self.num_workers
            ) + 1

            task_id = self.submit(
                worker_id,
                TASK_MAP,
                {
                    "operation": map_operation,
                    "record": record,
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

        # SHUFFLE
        grouped_data = self.shuffle(
            intermediate_pairs
        )

        # REDUCE
        reduce_task_ids = []

        for index, (key, values) in enumerate(
            grouped_data.items()
        ):
            worker_id = (
                index % self.num_workers
            ) + 1

            task_id = self.submit(
                worker_id,
                TASK_REDUCE,
                {
                    "operation": reduce_operation,
                    "key": key,
                    "values": values,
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

            key, value = result["value"]
            final_output[key] = value

        return final_output

    # CACHED MAPREDUCE EXECUTION
    def run_cached_mapreduce(
        self,
        graph,
        ranks,
        map_operation="pagerank",
        reduce_operation="pagerank",
    ):
        # Run MapReduce using worker-local graph caches.

        if not self.started:
            raise RuntimeError("Start the master first")

        validate_graph(graph)

        if set(graph) != set(ranks):
            raise ValueError(
                "Graph nodes and PageRank nodes must match"
            )

        # CACHED MAP
        map_task_ids = []

        for index, node in enumerate(graph):
            worker_id = (
                index % self.num_workers
            ) + 1

            task_id = self.submit(
                worker_id=worker_id,
                task_type=TASK_MAP_CACHED,
                payload={
                    "operation": map_operation,
                    "node": node,
                    "rank": ranks[node],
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

        # SHUFFLE
        grouped_data = self.shuffle(
            intermediate_pairs
        )

        # REDUCE
        reduce_task_ids = []

        for index, (key, values) in enumerate(
            grouped_data.items()
        ):
            worker_id = (
                index % self.num_workers
            ) + 1

            task_id = self.submit(
                worker_id=worker_id,
                task_type=TASK_REDUCE,
                payload={
                    "operation": reduce_operation,
                    "key": key,
                    "values": values,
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

            key, value = result["value"]
            final_output[key] = value

        return final_output

    # ALL-REDUCE EXTENSION
    def run_all_reduce(
        self,
        values,
        operation="sum",
    ):
        """
        Execute a master-coordinated All-Reduce.

        Each worker contributes one value.
        The master reduces all contributions.
        The global result is broadcast to every worker.

        Returns:
            {
                "operation": str,
                "result": number,
                "round_id": int,
                "worker_results": list,
            }
        """

        if not self.started:
            raise RuntimeError("Start the master first")

        operation = validate_operation(operation)

        # Accept a list/tuple or a dictionary keyed
        # by worker ID (1 through num_workers).
        if isinstance(values, dict):
            expected_ids = set(
                range(1, self.num_workers + 1)
            )

            if set(values) != expected_ids:
                raise ValueError(
                    "Values must contain every worker ID"
                )

            local_values = [
                values[worker_id]
                for worker_id in range(
                    1, self.num_workers + 1
                )
            ]

        else:
            if isinstance(values, (str, bytes)):
                raise ValueError(
                    "Values must be a numeric collection"
                )

            try:
                local_values = list(values)
            except TypeError as exc:
                raise ValueError(
                    "Values must be iterable"
                ) from exc

        if len(local_values) != self.num_workers:
            raise ValueError(
                "Exactly one value per worker is required"
            )

        for value in local_values:
            validate_number(value)

        # PHASE 1: COLLECT WORKER CONTRIBUTIONS
        contribution_ids = []

        for worker_id, local_value in enumerate(
            local_values,
            start=1,
        ):
            task_id = self.submit(
                worker_id=worker_id,
                task_type=TASK_ALLREDUCE_CONTRIBUTE,
                payload={"value": local_value},
            )

            contribution_ids.append(task_id)

        contributions = self.collect(
            contribution_ids
        )

        for result in contributions:
            if result["status"] != RESULT_SUCCESS:
                raise RuntimeError(
                    "All-Reduce contribution failed: "
                    f"{result.get('error')}"
                )

        # PHASE 2: GLOBAL REDUCTION
        global_result = reduce_values(
            [
                result["value"]
                for result in contributions
            ],
            operation,
        )

        # PHASE 3: BROADCAST GLOBAL RESULT
        round_id = self.allreduce_round + 1
        broadcast_ids = []

        for worker_id in range(
            1, self.num_workers + 1
        ):
            task_id = self.submit(
                worker_id=worker_id,
                task_type=TASK_ALLREDUCE_BROADCAST,
                payload={
                    "round_id": round_id,
                    "value": global_result,
                },
            )

            broadcast_ids.append(task_id)

        broadcast_results = self.collect(
            broadcast_ids
        )

        # PHASE 4: VERIFY BROADCAST
        for result in broadcast_results:
            if result["status"] != RESULT_SUCCESS:
                raise RuntimeError(
                    "All-Reduce broadcast failed: "
                    f"{result.get('error')}"
                )

            worker_value = result["value"]

            if (
                worker_value["round_id"] != round_id
                or worker_value["global_result"]
                != global_result
            ):
                raise RuntimeError(
                    "All-Reduce broadcast mismatch"
                )

        self.allreduce_round = round_id
        self.last_allreduce_result = global_result

        return {
            "operation": operation,
            "result": global_result,
            "round_id": round_id,
            "worker_results": broadcast_results,
        }

    def get_allreduce_results(self):
        
        # Retrieve the latest All-Reduce result from
        # every worker and verify consistency.

        if not self.started:
            raise RuntimeError("Start the master first")

        if self.allreduce_round == 0:
            raise RuntimeError(
                "No All-Reduce round has completed"
            )

        task_ids = []

        for worker_id in range(
            1, self.num_workers + 1
        ):
            task_ids.append(
                self.submit(
                    worker_id=worker_id,
                    task_type=TASK_ALLREDUCE_GET,
                    payload={
                        "round_id": self.allreduce_round,
                    },
                )
            )

        results = self.collect(task_ids)

        for result in results:
            if result["status"] != RESULT_SUCCESS:
                raise RuntimeError(
                    "All-Reduce retrieval failed: "
                    f"{result.get('error')}"
                )

            value = result["value"]

            if (
                value["round_id"] != self.allreduce_round
                or value["global_result"]
                != self.last_allreduce_result
            ):
                raise RuntimeError(
                    "Inconsistent All-Reduce result"
                )

        return results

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
