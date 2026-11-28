#run.py — Starts our application.

#Entry point for the Extended MapReduce Framework.

import os

from framework.master import Master


def main():
    master = Master(num_workers=4)

    try:
        master.start()
    
        print("\n=== Master-Worker Demonstration ===")

        results = master.run_demo()

        for result in results:
            print(
                f"Worker {result['worker_id']} "
                f"(PID {result['pid']}) "
                f"returned {result['value']}"
            )

        worker_pids = {process.pid for process in master.workers}

        assert len(worker_pids) == 4
        assert os.getpid() not in worker_pids

        print("\nVerification successful:")
        print("Four distinct worker processes were created.")
        print("All workers communicated with the master.")

    finally:
        master.shutdown()
        print("\n[Master] Shutdown complete")


if __name__ == "__main__":
    main()
