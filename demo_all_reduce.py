
# It shows all four reduction operations, confirms that every worker receives the same result, and demonstrates repeated All-Reduce rounds.

# Demonstration of the All-Reduce extension.

from framework.master import Master


def main():
    print("=" * 60)
    print("EXTENDED MAPREDUCE FRAMEWORK")
    print("STEP 7: ALL-REDUCE DEMONSTRATION")
    print("=" * 60)

    master = Master(num_workers=4)

    try:
        master.start()

        local_values = [10, 20, 30, 40]

        print("\nWorker contributions:")
        for worker_id, value in enumerate(
            local_values,
            start=1,
        ):
            print(f"Worker {worker_id}: {value}")

        for operation in (
            "sum",
            "min",
            "max",
            "mean",
        ):
            print("\n" + "-" * 60)
            print(f"Operation: {operation.upper()}")

            result = master.run_all_reduce(
                local_values,
                operation,
            )

            print(
                f"Global result: {result['result']}"
            )

            print(
                f"Round ID: {result['round_id']}"
            )

            worker_results = (
                master.get_allreduce_results()
            )

            for worker_result in worker_results:
                worker_id = worker_result["worker_id"]
                global_value = worker_result[
                    "value"
                ]["global_result"]

                print(
                    f"Worker {worker_id} received: "
                    f"{global_value}"
                )

        print("\n" + "=" * 60)
        print("ALL-REDUCE DEMONSTRATION COMPLETED")
        print("=" * 60)

    finally:
        master.shutdown()


if __name__ == "__main__":
    main()
