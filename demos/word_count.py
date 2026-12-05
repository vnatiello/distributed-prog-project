# demos/word_count.py
#
# Word count on traditional MapReduce. Prints the input text and the word counts

from pathlib import Path

from demos.common import NUM_WORKERS
from framework.master import Master


def main():
    input_path = Path(__file__).resolve().parent.parent / "data" / "input.txt"

    with input_path.open("r", encoding="utf-8") as file:
        lines = file.read().splitlines()

    master = Master(NUM_WORKERS)

    try:
        master.start()
        word_counts = master.run_mapreduce(list(enumerate(lines)), "word_count", "sum")

    finally:
        master.shutdown()

    print("\nInput text:")

    for line in lines:
        print(line)

    print("\nWord counts:")

    for word, count in sorted(word_counts.items()):
        print(f"{word}: {count}")


if (__name__ == "__main__"):
    main()
