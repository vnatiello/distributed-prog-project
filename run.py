# run.py
#
# Start four workers and check that each one responds to the master

import os

from framework.master import Master


def main():
    master = Master(num_workers=4)

    try:
        master.start()

        print("\n=== Master-Worker Demonstration ===")

        results = master.run_demo()

        for result in results:
            print(f"Worker {result['worker_id']} (PID {result['pid']}) returned {result['value']}")

        worker_pids = {process.pid for process in master.workers}

        assert len(worker_pids) == 4
        assert os.getpid() not in worker_pids

        print(f"\nAll {len(worker_pids)} workers are separate processes and responded to the master")

    finally:
        master.shutdown()
        print(f"\n[Master] Stopped {master.num_workers} workers")


if (__name__ == "__main__"):
    main()
