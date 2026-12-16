import sys
import unittest
from pathlib import Path
from subprocess import CalledProcessError, CompletedProcess
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "checks"))
from v16_application_model import DeleteRange, Entry, Put, Range, Response, Span
from v16_etcd_oracle import b64, compare, compare_candidate, encode, normalize, prefix_span, random_history


class OracleAdapterTest(unittest.TestCase):
    def test_official_gateway_bytes_and_int64(self):
        self.assertEqual(encode(Put(b"\xff", b"\x00", True)), ("put", {"key": "/w==", "value": "AA==", "prev_kv": True}))
        self.assertEqual(encode(Range(Span(b"a", unbounded=True), 2))[1]["range_end"], "AA==")
        self.assertEqual(encode(Range(Span(b"a"), 2))[1]["limit"], "2")
        self.assertNotIn("range_end", encode(DeleteRange(Span(b"a")))[1])
        with self.assertRaises(ValueError):
            encode(Range(Span(b"a", b"\x00")))

    def test_empty_value_and_metadata(self):
        kv = {"key": b64(b"a"), "create_revision": "2", "mod_revision": "3", "version": "2"}
        raw = {"header": {"revision": "3", "cluster_id": "123"}, "kvs": [kv], "count": "2", "more": True}
        self.assertEqual(normalize(Range(Span(b"a"), 1), raw), Response(3, kvs=(Entry(b"a", b"", 2, 3, 2),), count=2, more=True))
        self.assertEqual(normalize(DeleteRange(Span(b"a")), {"header": {"revision": "4"}, "deleted": "1", "prev_kvs": [kv]}), Response(4, previous=(Entry(b"a", b"", 2, 3, 2),), deleted=1))

    def test_differential_mismatch_is_not_silently_accepted(self):
        evidence = {"cases": []}
        with patch("v16_etcd_oracle.http", return_value=(200, {"header": {"revision": "99"}})):
            with self.assertRaises(AssertionError):
                compare("http://127.0.0.1:1", evidence)
        self.assertFalse(evidence["cases"][0]["matches"])

    def test_seeded_history_and_binary_prefixes(self):
        first = list(random_history(20261216, 256))
        self.assertEqual(first, list(random_history(20261216, 256)))
        self.assertNotEqual(first, list(random_history(20261217, 256)))
        self.assertEqual({type(operation) for operation in first}, {Range, Put, DeleteRange})
        self.assertTrue(any(isinstance(operation, Put) and operation.value == b"" for operation in first))
        self.assertTrue(any(isinstance(operation, Range) and operation.limit > 0 for operation in first))
        self.assertEqual(prefix_span(b"\0\xff"), Span(b"\0\xff", b"\x01"))
        self.assertEqual(prefix_span(b"\xff\xff"), Span(b"\xff\xff", unbounded=True))
        for operation in first:
            encode(operation)

    def test_candidate_failure_preserves_raw_diagnostics(self):
        operation = Range(Span(b"a"))
        trace = [({}, operation, Response(1), ())]
        evidence = {}
        failed = CompletedProcess([], 9, stdout="partial stdout", stderr="forced failure")
        with patch("v16_etcd_oracle.subprocess.run", return_value=failed):
            with self.assertRaises(CalledProcessError):
                compare_candidate(Path(sys.executable), trace, evidence)
        self.assertEqual(evidence["candidate"]["exit"], 9)
        self.assertEqual(evidence["candidate"]["stdout"], "partial stdout")
        self.assertEqual(evidence["candidate"]["stderr"], "forced failure")
        self.assertEqual(evidence["candidate"]["matched"], 0)


if __name__ == "__main__":
    unittest.main()
