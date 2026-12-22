"""Read native Avro output independently of the Rust encoder."""

import tempfile
import unittest
from pathlib import Path

import numpy as np
from fastavro import reader
from nominal_streaming import AvroWriter


class AvroWriterTests(unittest.TestCase):
    def setUp(self) -> None:
        """Give each test a fresh destination."""
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "data.avro"

    def test_all_value_types(self) -> None:
        """Preserve the AvroStream branches, including nested and empty arrays."""
        times = np.array([1_767_268_800_000_000_000, 1_767_268_800_000_000_001], dtype=np.uint64)
        tags = {"位置": "inlet", "test": ""}
        rid = "ri.catalog.main.dataset.abc123"
        with AvroWriter(self.path, dataset_rid=rid) as writer:
            writer.write_batch("temperature", times, np.array([1.5, -2.5], dtype=np.float32), tags=tags)
            writer.write_batch("counter", times, np.array([2**53 + 1, -(2**63)]), kind="int64")
            writer.write_batch("bits", times, np.array([2**63, 2**64 - 1], dtype=np.uint64), kind="uint64")
            writer.write_batch("state", times, ["Ω", ""], kind="string")
            writer.write_batch("vector", times, [[], [1.5, 2.5]], kind="double_array")
            writer.write_batch("labels", times, [["a", "b"], []], kind="string_array")
            writer.write_batch("event", times, ['{"id":1}', "{}"], kind="json")
        with self.path.open("rb") as file:
            records = reader(file)
            self.assertEqual(records.codec, "zstandard")
            self.assertEqual(records.metadata["nominal.dataset_rid"], rid)
            data = {r["channel"]: r for r in records}
        self.assertEqual(data["temperature"]["tags"], tags)
        self.assertEqual(data["temperature"]["timestamps"], times.tolist())
        self.assertEqual(data["temperature"]["values"], [1.5, -2.5])
        self.assertEqual(data["counter"]["values"], [2**53 + 1, -(2**63)])
        self.assertEqual(data["bits"]["values"], [-(2**63), -1])
        self.assertEqual(data["state"]["values"], ["Ω", ""])
        self.assertEqual(data["vector"]["values"], [{"items": []}, {"items": [1.5, 2.5]}])
        self.assertEqual(data["labels"]["values"], [{"items": ["a", "b"]}, {"items": []}])
        self.assertEqual(data["event"]["values"], [{"json": '{"id":1}'}, {"json": "{}"}])

    def test_multiple_blocks_and_flush(self) -> None:
        """Keep strided columns aligned over block boundaries and make flush visible."""
        times = np.arange(200_000, dtype=np.int64)[::-2]
        values = np.arange(200_000, dtype=np.float64)[::2]
        with AvroWriter(self.path) as writer:
            writer.write_batch("value", times, values, tags={"id": "a"})
            writer.flush()
            with self.path.open("rb") as file:
                records = list(reader(file))
            self.assertGreater(len(records), 1)
            self.assertTrue(all(r["channel"] == "value" and r["tags"] == {"id": "a"} for r in records))
            self.assertEqual([t for r in records for t in r["timestamps"]], times.tolist())
            self.assertEqual([v for r in records for v in r["values"]], values.tolist())
            writer.write_batch("last", [0], [3])
        writer.close()
        with self.assertRaisesRegex(ValueError, "closed"):
            writer.write_batch("late", [0], [4])
        with self.path.open("rb") as file:
            self.assertEqual(list(reader(file))[-1]["channel"], "last")

    def test_invalid_input_and_overwrite(self) -> None:
        """Reject bad inputs before replacing a file or appending a partial batch."""
        self.path.write_bytes(b"prior")
        with self.assertRaises(FileExistsError):
            AvroWriter(self.path)
        with self.assertRaises(ValueError):
            AvroWriter(self.path, codec="unknown", overwrite=True)
        self.assertEqual(self.path.read_bytes(), b"prior")
        with AvroWriter(self.path, codec="snappy", overwrite=True) as writer:
            with self.assertRaises(ValueError):
                writer.write_batch("bad", [1], [])
            with self.assertRaises(OverflowError):
                writer.write_batch("bad", np.array([2**63], dtype=np.uint64), [0])
            with self.assertRaises(TypeError):
                writer.write_batch("bad", [1], np.ma.array([1.5], mask=[True]))
            writer.write_batch("good", [1], [42], kind="int64")
        with self.path.open("rb") as file:
            records = reader(file)
            self.assertEqual(records.codec, "snappy")
            self.assertEqual(list(records), [{"channel": "good", "timestamps": [1], "values": [42], "tags": {}}])
