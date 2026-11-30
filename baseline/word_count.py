# connecting the Word Count application to the existing MapReduce framework.

# Word Count application using the traditional MapReduce framework.

from pathlib import Path

from framework.master import Master


def read_input_file(input_path):
    # Read input text as individual lines.

    path = Path(input_path)

    with path.open("r", encoding="utf-8") as file:
        return file.readlines()


def write_output_file(output_path, word_counts):
    # Write sorted word counts to a text file.

    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", encoding="utf-8") as file:
        for word, count in sorted(word_counts.items()):
            file.write(f"{word}\t{count}\n")


def run_word_count(input_path, output_path, num_workers=4):
    # Execute Word Count using the MapReduce framework.

    # Key each line by its position in the file.
    input_data = list(enumerate(read_input_file(input_path)))

    master = Master(num_workers=num_workers)

    try:
        master.start()

        word_counts = master.run_mapreduce(
            input_data=input_data,
            map_operation="word_count",
            reduce_operation="sum",
        )

        write_output_file(output_path, word_counts)

        return word_counts

    finally:
        master.shutdown()


def main():
    project_root = Path(__file__).resolve().parent.parent

    input_path = project_root / "data" / "input.txt"
    output_path = project_root / "data" / "output.txt"

    print("=== Traditional MapReduce Word Count ===")

    word_counts = run_word_count(
        input_path=input_path,
        output_path=output_path,
        num_workers=4,
    )

    print("\nFinal Word Count Results:")

    for word, count in sorted(word_counts.items()):
        print(f"{word}: {count}")

    print(f"\nResults saved to: {output_path}")


if __name__ == "__main__":
    main()
