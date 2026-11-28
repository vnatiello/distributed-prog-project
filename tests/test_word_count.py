# Automated Word Count tests - verify our application with different input conditions.

# Tests for the traditional MapReduce Word Count application.

import tempfile
import unittest
from pathlib import Path

from baseline.mapper import execute_map
from baseline.word_count import (
    read_input_file,
    write_output_file,
    run_word_count,
)


class TestWordCount(unittest.TestCase):

    def test_word_count_mapper(self):
        result = execute_map(
            "word_count",
            "MapReduce is Powerful"
        )

        self.assertEqual(
            result,
            [
                ("mapreduce", 1),
                ("is", 1),
                ("powerful", 1),
            ]
        )

    def test_mapper_repeated_words(self):
        result = execute_map(
            "word_count",
            "apple apple banana"
        )

        self.assertEqual(
            result,
            [
                ("apple", 1),
                ("apple", 1),
                ("banana", 1),
            ]
        )

    def test_mapper_empty_line(self):
        result = execute_map("word_count", "")

        self.assertEqual(result, [])

    def test_read_input_file(self):
        with tempfile.TemporaryDirectory() as directory:
            input_path = Path(directory) / "input.txt"

            input_path.write_text(
                "hello world\nhello again\n",
                encoding="utf-8",
            )

            lines = read_input_file(input_path)

            self.assertEqual(
                lines,
                ["hello world\n", "hello again\n"],
            )

    def test_write_output_file(self):
        with tempfile.TemporaryDirectory() as directory:
            output_path = Path(directory) / "output.txt"

            write_output_file(
                output_path,
                {"banana": 1, "apple": 2},
            )

            self.assertEqual(
                output_path.read_text(encoding="utf-8"),
                "apple\t2\nbanana\t1\n",
            )

    def test_complete_word_count(self):
        with tempfile.TemporaryDirectory() as directory:
            input_path = Path(directory) / "input.txt"
            output_path = Path(directory) / "output.txt"

            input_path.write_text(
                "MapReduce is powerful\n"
                "MapReduce processes data\n"
                "Data processing is powerful\n",
                encoding="utf-8",
            )

            result = run_word_count(
                input_path,
                output_path,
                num_workers=4,
            )

            self.assertEqual(
                result,
                {
                    "mapreduce": 2,
                    "is": 2,
                    "powerful": 2,
                    "processes": 1,
                    "data": 2,
                    "processing": 1,
                },
            )

            self.assertTrue(output_path.exists())

    def test_empty_input_file(self):
        with tempfile.TemporaryDirectory() as directory:
            input_path = Path(directory) / "input.txt"
            output_path = Path(directory) / "output.txt"

            input_path.write_text("", encoding="utf-8")

            result = run_word_count(
                input_path,
                output_path,
                num_workers=4,
            )

            self.assertEqual(result, {})
            self.assertEqual(
                output_path.read_text(encoding="utf-8"),
                "",
            )

    def test_single_worker(self):
        with tempfile.TemporaryDirectory() as directory:
            input_path = Path(directory) / "input.txt"
            output_path = Path(directory) / "output.txt"

            input_path.write_text(
                "apple banana apple",
                encoding="utf-8",
            )

            result = run_word_count(
                input_path,
                output_path,
                num_workers=1,
            )

            self.assertEqual(
                result,
                {"apple": 2, "banana": 1},
            )


if __name__ == "__main__":
    unittest.main()
