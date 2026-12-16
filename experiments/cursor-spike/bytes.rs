#![feature(btree_cursors)]
use std::collections::BTreeMap;
use std::ops::Bound::Included;

fn scan(map: &mut BTreeMap<Vec<u8>, u64>, start: &[u8], end: Option<&[u8]>) -> Vec<(Vec<u8>, u64)> {
    let mut out = Vec::new();
    if end.is_some_and(|hi| start >= hi) {
        return out;
    }
    let mut cursor = map.lower_bound_mut(Included(start));
    while let Some((key, value)) = cursor.next() {
        if end.is_some_and(|hi| key.as_slice() >= hi) {
            break;
        }
        out.push((key.clone(), *value));
    }
    out
}
#[test]
fn byte_intervals() {
    let keys = [b"\0".as_slice(), b"a", b"a\0", b"a\xff", b"b", b"\xff", b"\xff\xff"];
    let mut map: BTreeMap<_, _> = keys.iter().enumerate()
        .map(|(i, k)| (k.to_vec(), i as u64)).collect();
    let a = b"a\0".to_vec();
    let b = a.clone();
    assert_ne!(a.as_ptr(), b.as_ptr());
    assert_eq!(map.insert(a, 88), Some(2));
    assert_eq!(map.insert(b, 99), Some(88));
    assert_eq!(map.len(), keys.len());
    let before = map.clone();
    for start in keys {
        for end in keys.into_iter().map(Some).chain(std::iter::once(None)) {
            let expected: Vec<_> = before.iter()
                .filter(|(k, _)| k.as_slice() >= start && end.is_none_or(|hi| k.as_slice() < hi))
                .map(|(k, v)| (k.clone(), *v)).collect();
            assert_eq!(scan(&mut map, start, end), expected);
            assert_eq!(map, before);
        }
    }
}
