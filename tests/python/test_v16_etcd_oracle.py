import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "checks"))
from v16_application_model import DeleteRange, Entry, Put, Range, Response, Span
from v16_etcd_oracle import b64, compare, encode, normalize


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


if __name__ == "__main__":
    unittest.main()
