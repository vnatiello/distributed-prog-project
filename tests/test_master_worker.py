# test_master_worker.py is an automated test suite used to verify the correctness of the master-worker architecture. 
# It is not part of the framework's runtime functionality. The actual framework implementation is contained in files such as master.py, worker.py, and communication.py.

#Tests for the master-worker architecture.

import os
import unittest

from framework.master import Master
from framework.communication import (
    TASK_PING,
    TASK_SQUARE,
    RESULT_SUCCESS,
    RESULT_ERROR,
)


class TestMasterWorker(unittest.TestCase):

    def setUp(self):
        self.master = Master(num_workers=4)
        self.master.start()

    def tearDown(self):
        self.master.shutdown()

    def test_four_independent_processes(self):
        pids = [process.pid for process in self.master.workers]

        self.assertEqual(len(pids), 4)
        self.assertEqual(len(set(pids)), 4)
        self.assertNotIn(os.getpid(), pids)

        for process in self.master.workers:
            self.assertTrue(process.is_alive())

    def test_ping_all_workers(self):
        task_ids = [
            self.master.submit(worker_id, TASK_PING)
            for worker_id in range(1, 5)
        ]

        results = self.master.collect(task_ids)

        self.assertEqual(len(results), 4)

        for result in results:
            self.assertEqual(result["status"], RESULT_SUCCESS)
            self.assertEqual(result["value"], "PONG")

    def test_square_computation(self):
        task_ids = [
            self.master.submit(worker_id, TASK_SQUARE, worker_id)
            for worker_id in range(1, 5)
        ]

        results = self.master.collect(task_ids)

        values = {
            result["worker_id"]: result["value"]
            for result in results
        }

        self.assertEqual(
            values,
            {1: 1, 2: 4, 3: 9, 4: 16}
        )

    def test_invalid_task_payload(self):
        task_id = self.master.submit(
            1, TASK_SQUARE, "not-a-number"
        )

        result = self.master.collect([task_id])[0]

        self.assertEqual(result["status"], RESULT_ERROR)
        self.assertIn("requires a number", result["error"])

    def test_invalid_worker_id(self):
        with self.assertRaises(ValueError):
            self.master.submit(5, TASK_PING)


if __name__ == "__main__":
    unittest.main()
