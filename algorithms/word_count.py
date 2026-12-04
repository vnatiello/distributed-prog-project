# algorithms/word_count.py
#
# connecting the Word Count application to the existing MapReduce framework.

from pathlib import Path

from framework.master import Master


def main():
    project_root = Path(__file__).resolve().parent.parent
    input_path = project_root / "data" / "input.txt"
    output_path = project_root / "data" / "output.txt"

    print("=== Traditional MapReduce Word Count ===")

    # First read the input file line by line and key each line by its index
    with input_path.open("r", encoding="utf-8") as file:
        input_data = list(enumerate(file.readlines()))

    # Next run word count as a single MapReduce job
    master = Master(num_workers=4)

    try:
        master.start()

        word_counts = master.run_mapreduce(input_data, "word_count", "sum")

    finally:
        master.shutdown()

    # Last write the sorted word counts to a text file
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with output_path.open("w", encoding="utf-8") as file:
        for word, count in sorted(word_counts.items()):
            file.write(f"{word}\t{count}\n")

    print("\nFinal Word Count Results:")

    for word, count in sorted(word_counts.items()):
        print(f"{word}: {count}")

    print(f"\nResults saved to: {output_path}")


if (__name__ == "__main__"):
    main()
