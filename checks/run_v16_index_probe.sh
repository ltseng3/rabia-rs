#!/usr/bin/env bash
# Exploratory standard-library integration probe, NOT a verified storage engine.
# Functional tests and primitive verifier control must pass. Feature/spec
# probes retain exact exit statuses; a failed probe is not a passing proof.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
OUT="$ROOT/evidence/v16-index"
VERUS="${VERUS_BIN:-verus}"
mkdir -p "$OUT"
git -C "$ROOT" rev-parse HEAD | tee "$OUT/commit.txt"
rustc --version | tee "$OUT/rust.txt"
"$VERUS" --version | tee "$OUT/verus.txt"
cat > "$OUT/functional.rs" <<'RS'
use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Included, Unbounded};

fn interval(map: &BTreeMap<Vec<u8>, u64>, start: &[u8], end: Option<&[u8]>) -> Vec<Vec<u8>> {
    // BTreeMap::range panics on reversed bounds; normalize the empty interval.
    if end.is_some_and(|end| start >= end) {
        return Vec::new();
    }
    map.range::<[u8], _>((Included(start), end.map_or(Unbounded, Excluded)))
        .map(|(key, _)| key.clone())
        .collect()
}

fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut result = prefix.to_vec();
    while let Some(byte) = result.pop() {
        if byte < u8::MAX {
            result.push(byte + 1);
            return Some(result);
        }
    }
    None
}

#[test]
fn equal_content_different_allocations() {
    let first = vec![0, 255];
    let second = first.clone();
    assert_ne!(first.as_ptr(), second.as_ptr());
    let mut map = BTreeMap::new();
    assert_eq!(map.insert(first, 1), None);
    assert_eq!(map.insert(second, 2), Some(1));
    assert_eq!(map.len(), 1);
    assert_eq!(map.get(&[0u8, 255][..]), Some(&2));
}

#[test]
fn exact_interval_and_prefix_boundaries() {
    let keys = [b"\0".as_slice(), b"a", b"a\0", b"a\xff", b"b", b"\xff", b"\xff\xff"];
    let map: BTreeMap<_, _> = keys.into_iter().map(|k| (k.to_vec(), 1)).collect();
    assert_eq!(interval(&map, b"a", Some(b"b")), vec![b"a".to_vec(), b"a\0".to_vec(), b"a\xff".to_vec()]);
    assert_eq!(interval(&map, b"\xff", None), vec![b"\xff".to_vec(), b"\xff\xff".to_vec()]);
    assert_eq!(prefix_end(b"a\xff"), Some(b"b".to_vec()));
    assert_eq!(prefix_end(b"\xff"), None);
    assert!(interval(&map, b"b", Some(b"a")).is_empty());
    assert!(interval(&map, b"a", Some(b"a")).is_empty());
    for start in keys {
        for end in keys {
            let expected: Vec<_> = keys.iter().filter(|k| start <= **k && **k < end).map(|k| k.to_vec()).collect();
            assert_eq!(interval(&map, start, Some(end)), expected);
        }
        let upper = prefix_end(start);
        let expected: Vec<_> = keys.iter().filter(|k| k.starts_with(start)).map(|k| k.to_vec()).collect();
        assert_eq!(interval(&map, start, upper.as_deref()), expected);
    }
}
RS
cat > "$OUT/cursor_stable.rs" <<'RS'
use std::collections::BTreeMap;
use std::ops::Bound::Included;
fn main() {
    let mut map = BTreeMap::new();
    let key = vec![1u8];
    map.insert(key.clone(), 1u64);
    let mut cursor = map.lower_bound_mut(Included(&key));
    assert_eq!(cursor.next().map(|(k, _)| k.clone()), Some(key));
}
RS
cat > "$OUT/primitive_control.rs" <<'RS'
use vstd::prelude::*;
use vstd::laws_cmp::obeys_cmp;
verus! {
proof fn primitive_laws()
    ensures obeys_cmp::<u64>()
{
    broadcast use vstd::laws_cmp::group_laws_cmp;
}
}
fn main() {}
RS
cat > "$OUT/vec_ord.rs" <<'RS'
use vstd::prelude::*;
use vstd::laws_cmp::obeys_cmp;
verus! {
proof fn byte_vector_laws()
    ensures obeys_cmp::<Vec<u8>>()
{
    broadcast use vstd::laws_cmp::group_laws_cmp;
}
}
fn main() {}
RS
cat > "$OUT/range_spec.rs" <<'RS'
use std::collections::BTreeMap;
use vstd::prelude::*;
verus! {
fn first_in_range() -> (result: Option<u64>)
    ensures result == Some(2u64)
{
    let mut map = BTreeMap::new();
    map.insert(1u64, 10u64);
    map.insert(2u64, 20u64);
    map.insert(4u64, 40u64);
    let mut iter = map.range(2u64..4u64);
    match iter.next() {
        Some((key, _)) => Some(*key),
        None => None,
    }
}
}
fn main() {}
RS
sha256sum "$ROOT/checks/run_v16_index_probe.sh" "$OUT/"*.rs | tee "$OUT/source.sha256"
rustc --edition=2024 --test "$OUT/functional.rs" -o "$OUT/functional"
"$OUT/functional" --nocapture 2>&1 | tee "$OUT/functional.log"
"$VERUS" --no-cheating "$OUT/primitive_control.rs" 2>&1 | tee "$OUT/primitive_control.log"
probe() {
    local name=$1
    shift
    printf '%q ' "$@" > "$OUT/$name.command"
    printf '\n' >> "$OUT/$name.command"
    set +e
    "$@" > "$OUT/$name.log" 2>&1
    local status=$?
    set -e
    printf '%s\n' "$status" | tee "$OUT/$name.exit"
    cat "$OUT/$name.log"
    printf '%s exit=%s (investigation, not acceptance)\n' "$name" "$status"
}
probe cursor_stable rustc --edition=2024 "$OUT/cursor_stable.rs" -o "$OUT/cursor_stable"
probe vec_ord "$VERUS" --no-cheating "$OUT/vec_ord.rs"
probe range_spec "$VERUS" --no-cheating "$OUT/range_spec.rs"
