"""V16a executable reference semantics, NOT production storage or a proof.

Commands are normalized, immutable and versioned. Physical ordering and storage
are deliberately absent from the model. All transitions return a new state.
"""
from dataclasses import dataclass, replace

MAX_I64 = (1 << 63) - 1
SCHEMA_VERSION = 1


@dataclass(frozen=True)
class Span:
    start: bytes
    end: bytes | None = None  # None is exact, unless unbounded is set.
    unbounded: bool = False

    def valid(self):
        return bool(self.start) and (not self.unbounded or self.end is None)

    def contains(self, key):
        if self.unbounded:
            return key >= self.start
        if self.end is None:
            return key == self.start
        return self.start <= key < self.end


@dataclass(frozen=True)
class Entry:
    key: bytes
    value: bytes
    create_revision: int
    mod_revision: int
    version: int


@dataclass(frozen=True)
class Range:
    span: Span
    limit: int = 0
    keys_only: bool = False
    count_only: bool = False


@dataclass(frozen=True)
class Put:
    key: bytes
    value: bytes
    prev_kv: bool = False


@dataclass(frozen=True)
class DeleteRange:
    span: Span
    prev_kv: bool = False


@dataclass(frozen=True)
class Request:
    operation: Range | Put | DeleteRange
    request_id: tuple[bytes, int] | None = None
    schema: int = SCHEMA_VERSION


@dataclass(frozen=True)
class Change:
    revision: int
    ordinal: int
    before: Entry | None
    after: Entry | None


@dataclass(frozen=True)
class Response:
    revision: int
    kvs: tuple[Entry, ...] = ()
    previous: tuple[Entry, ...] = ()
    count: int = 0
    more: bool = False
    deleted: int = 0
    error: str | None = None


@dataclass(frozen=True)
class State:
    revision: int = 1
    entries: tuple[Entry, ...] = ()
    # Reference-only unbounded replay records. No retirement guarantee yet.
    requests: tuple[tuple[Request, Response], ...] = ()
    batches: tuple[tuple[bytes, tuple[Request, ...]], ...] = ()
    applied_slot: int = 0


def checked_increment(value):
    if not 0 <= value < MAX_I64:
        raise OverflowError("counter exhausted")
    return value + 1


def execute(state, request):
    """Return (new state, response, changes); errors never mutate keyspace."""
    if request.schema != SCHEMA_VERSION:
        return state, Response(state.revision, error="unsupported_schema"), ()
    if request.request_id is not None:
        for old, response in state.requests:
            if old.request_id == request.request_id:
                if old == request:
                    return state, response, ()
                return state, Response(state.revision, error="id_conflict"), ()
    new, response, changes = execute_operation(state, request.operation)
    if request.request_id is not None:
        new = replace(new, requests=new.requests + ((request, response),))
    return new, response, changes


def execute_operation(state, operation):
    entries = {entry.key: entry for entry in state.entries}
    revision = state.revision
    if isinstance(operation, (Range, DeleteRange)):
        if not operation.span.valid():
            return state, Response(revision, error="invalid_span"), ()
        matches = tuple(entries[k] for k in sorted(entries) if operation.span.contains(k))
    if isinstance(operation, Range):
        if not 0 <= operation.limit <= MAX_I64:
            return state, Response(revision, error="invalid_limit"), ()
        if operation.count_only:
            return state, Response(revision, count=len(matches)), ()
        selected = matches[:operation.limit] if operation.limit else matches
        if operation.keys_only:
            selected = tuple(replace(e, value=b"") for e in selected)
        return state, Response(revision, kvs=selected, count=len(matches), more=len(selected) < len(matches)), ()
    if isinstance(operation, Put):
        if not operation.key:
            return state, Response(revision, error="empty_key"), ()
        old = entries.get(operation.key)
        try:
            revision = checked_increment(revision)
            version = checked_increment(old.version) if old else 1
        except OverflowError:
            return state, Response(state.revision, error="counter_exhausted"), ()
        entry = Entry(operation.key, operation.value, old.create_revision if old else revision, revision, version)
        entries[entry.key] = entry
        new = replace(state, revision=revision, entries=tuple(entries[k] for k in sorted(entries)))
        previous = (old,) if old is not None and operation.prev_kv else ()
        return new, Response(revision, previous=previous), (Change(revision, 0, old, entry),)
    if isinstance(operation, DeleteRange):
        if not matches:
            return state, Response(revision), ()
        try:
            revision = checked_increment(revision)
        except OverflowError:
            return state, Response(state.revision, error="counter_exhausted"), ()
        for entry in matches:
            del entries[entry.key]
        new = replace(state, revision=revision, entries=tuple(entries[k] for k in sorted(entries)))
        changes = tuple(Change(revision, i, entry, None) for i, entry in enumerate(matches))
        return new, Response(revision, previous=matches if operation.prev_kv else (), deleted=len(matches)), changes
    raise TypeError("not a normalized operation")


def apply_slot(state, slot, batch_id=None, requests=()):
    """Install one next slot. Repeated exact batches produce no new effects.

    Batch conflicts and noncontiguous slots are invalid histories, not client
    errors. Replies are paired with positions in the returned response tuple.
    """
    if slot != checked_increment(state.applied_slot):
        raise ValueError("noncontiguous slot")
    if batch_id is None:
        if requests:
            raise ValueError("empty slot has commands")
        return replace(state, applied_slot=slot), (), ()
    if not isinstance(batch_id, bytes) or not batch_id or not isinstance(requests, tuple) or not requests:
        raise ValueError("invalid batch")
    for old_id, old_requests in state.batches:
        if old_id == batch_id:
            if old_requests != requests:
                raise ValueError("conflicting batch")
            return replace(state, applied_slot=slot), (), ()
    current, responses, changes = state, [], []
    for request in requests:
        current, response, records = execute(current, request)
        responses.append(response)
        changes.extend(records)
    current = replace(current, applied_slot=slot, batches=current.batches + ((batch_id, requests),))
    return current, tuple(responses), tuple(changes)
