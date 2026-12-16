import sys
import unittest
from dataclasses import replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "checks"))
from v16_application_model import (  # noqa: E402
    MAX_I64, Change, DeleteRange, Entry, Put, Range, Request, Span, State,
    apply_slot, execute,
)


class ApplicationModelTest(unittest.TestCase):
    def test_identical_put_and_recreation(self):
        s, r, c = execute(State(), Request(Put(b"k", b"")))
        self.assertEqual((s.revision, r.revision, c[0].after), (2, 2, Entry(b"k", b"", 2, 2, 1)))
        s, r, c = execute(s, Request(Put(b"k", b"", True)))
        self.assertEqual((s.revision, r.previous, c[0].after), (3, (Entry(b"k", b"", 2, 2, 1),), Entry(b"k", b"", 2, 3, 2)))
        s, r, c = execute(s, Request(DeleteRange(Span(b"k"), True)))
        self.assertEqual((s.revision, r.deleted, c[0].after), (4, 1, None))
        s, _, _ = execute(s, Request(Put(b"k", b"x")))
        self.assertEqual(s.entries, (Entry(b"k", b"x", 5, 5, 1),))

    def test_range_binary_boundaries_and_limit(self):
        s = State()
        for key in (b"\xff", b"a\xff", b"a\x00", b"a", b"b", b"\x00"):
            s, _, _ = execute(s, Request(Put(key, key)))
        unchanged, r, c = execute(s, Request(Range(Span(b"a", b"b"), 2)))
        self.assertEqual((tuple(e.key for e in r.kvs), r.count, r.more), ((b"a", b"a\x00"), 3, True))
        self.assertEqual((unchanged, c), (s, ()))
        _, r, _ = execute(s, Request(Range(Span(b"a", b"b"))))
        self.assertEqual(tuple(e.key for e in r.kvs), (b"a", b"a\x00", b"a\xff"))
        _, r, _ = execute(s, Request(Range(Span(b"\xff", unbounded=True))))
        self.assertEqual(tuple(e.key for e in r.kvs), (b"\xff",))

    def test_absent_empty_and_read_options(self):
        s, _, _ = execute(State(), Request(Put(b"k", b"")))
        _, present, _ = execute(s, Request(Range(Span(b"k"))))
        _, absent, _ = execute(s, Request(Range(Span(b"missing"))))
        self.assertEqual((present.count, present.kvs[0].value, absent.count), (1, b"", 0))
        s, _, _ = execute(s, Request(Put(b"l", b"value")))
        _, count, _ = execute(s, Request(Range(Span(b"k", unbounded=True), count_only=True)))
        _, keys, _ = execute(s, Request(Range(Span(b"l"), keys_only=True)))
        self.assertEqual((count.count, count.kvs, keys.kvs[0].value), (2, (), b""))

    def test_delete_is_single_revision_with_ordered_changes(self):
        s = State()
        for key in (b"c", b"b", b"a"):
            s, _, _ = execute(s, Request(Put(key, b"v")))
        s, r, changes = execute(s, Request(DeleteRange(Span(b"a", b"c"), True)))
        self.assertEqual((s.revision, r.deleted, tuple(e.key for e in r.previous)), (5, 2, (b"a", b"b")))
        self.assertEqual(tuple((c.revision, c.ordinal, c.before.key) for c in changes), ((5, 0, b"a"), (5, 1, b"b")))
        self.assertEqual(tuple(e.key for e in s.entries), (b"c",))
        self.assertEqual(execute(s, Request(DeleteRange(Span(b"a"))))[0], s)

    def test_replay_and_conflict(self):
        req = Request(Put(b"k", b"v", True), (b"client", 1))
        s, first, _ = execute(State(), req)
        s, _, _ = execute(s, Request(Put(b"k", b"later")))
        self.assertEqual(execute(s, req), (s, first, ()))
        after, conflict, changes = execute(s, replace(req, operation=Put(b"k", b"other")))
        self.assertEqual((after, conflict.error, changes), (s, "id_conflict", ()))
        after, _, _ = execute(s, Request(req.operation))
        self.assertEqual(after.revision, s.revision + 1)

    def test_slots_and_batch_identity(self):
        reqs = (Request(Put(b"k", b"v")), Request(Range(Span(b"k"))))
        s, replies, changes = apply_slot(State(), 1, b"batch", reqs)
        self.assertEqual((len(replies), len(changes), replies[1].kvs[0].value), (2, 1, b"v"))
        repeated, replies, changes = apply_slot(s, 2, b"batch", reqs)
        self.assertEqual((repeated.revision, repeated.applied_slot, replies, changes), (2, 2, (), ()))
        empty, _, _ = apply_slot(repeated, 3)
        self.assertEqual(empty, replace(repeated, applied_slot=3))
        with self.assertRaises(ValueError):
            apply_slot(empty, 5)
        with self.assertRaises(ValueError):
            apply_slot(empty, 4, b"batch", (Request(Put(b"k", b"other")),))

    def test_checked_revision_and_version(self):
        s = State(revision=MAX_I64)
        after, r, changes = execute(s, Request(Put(b"k", b"v")))
        self.assertEqual((after, r.error, changes), (s, "counter_exhausted", ()))
        s = State(revision=MAX_I64 - 1, entries=(Entry(b"k", b"v", 1, 2, MAX_I64),))
        after, r, changes = execute(s, Request(Put(b"k", b"v")))
        self.assertEqual((after, r.error, changes), (s, "counter_exhausted", ()))

    def test_invalid_commands_do_not_change_keyspace(self):
        s = State()
        for req in (Request(Put(b"", b"v")), Request(Range(Span(b"k"), -1)), Request(Range(Span(b""))), Request(Put(b"k", b"v"), schema=2)):
            after, r, changes = execute(s, req)
            self.assertEqual((after, changes), (s, ()))
            self.assertIsNotNone(r.error)


if __name__ == "__main__":
    unittest.main()
