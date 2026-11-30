# Test MapReduce implementation manually

# Demonstrate traditional MapReduce execution.

from framework.master import Master


def main():
    master = Master(num_workers=4)

    try:
        master.start()

        data = [
            "apple",
            "banana",
            "apple",
            "orange",
            "banana",
            "apple",
        ]

        print("\n=== Traditional MapReduce Demo ===")

        result = master.run_mapreduce(
            input_data=list(enumerate(data)),
            map_operation="emit_one",
            reduce_operation="sum",
        )

        print("\nFinal MapReduce output:")
        for key, value in sorted(result.items()):
            print(f"{key}: {value}")

    finally:
        master.shutdown()


if __name__ == "__main__":
    main()
