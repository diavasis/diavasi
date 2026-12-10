use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

use super::error::{CoreError, CoreResult};

/// One component of a total ordering tuple.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OrderingAtom {
    /// A signed integer, timestamp, or complemented descending value.
    I64(i64),
    /// An unsigned integer, such as a synthetic id or a Redis stream id part.
    U64(u64),
    /// Bytes compared lexicographically: text in byte order, a binary key, or an encoded descending value.
    Bytes(Vec<u8>),
}

impl PartialOrd for OrderingAtom {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderingAtom {
    fn cmp(&self, other: &Self) -> Ordering {
        use OrderingAtom::*;
        match (self, other) {
            (I64(a), I64(b)) => a.cmp(b),
            (U64(a), U64(b)) => a.cmp(b),
            (Bytes(a), Bytes(b)) => a.cmp(b),
            (I64(_), _) => Ordering::Less,
            (_, I64(_)) => Ordering::Greater,
            (U64(_), Bytes(_)) => Ordering::Less,
            (Bytes(_), U64(_)) => Ordering::Greater,
        }
    }
}

/// A record's position in the group's total order: a non-empty tuple of
/// [`OrderingAtom`]s, compared left to right.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct OrderingValue(Vec<OrderingAtom>);

impl OrderingValue {
    /// A tuple of atoms. Fails when `atoms` is empty.
    ///
    /// Atoms of different kinds compare `I64 < U64 < Bytes`. A cursor
    /// serializes as a JSON array of tagged atoms, for example
    /// `[{"I64": 1700000000123456}, {"I64": 42}]`.
    ///
    /// ```
    /// use diavasi::core::{OrderingAtom, OrderingValue};
    /// let a = OrderingValue::new(vec![OrderingAtom::I64(1), OrderingAtom::Bytes(b"b".to_vec())])?;
    /// let b = OrderingValue::new(vec![OrderingAtom::I64(2)])?;
    /// assert!(a < b);
    /// assert_eq!(serde_json::to_string(&b).unwrap(), r#"[{"I64":2}]"#);
    /// # Ok::<(), diavasi::core::CoreError>(())
    /// ```
    pub fn new(atoms: Vec<OrderingAtom>) -> CoreResult<Self> {
        if atoms.is_empty() {
            return Err(CoreError::InvalidArgument(
                "ordering tuple must be non-empty".into(),
            ));
        }
        Ok(Self(atoms))
    }

    /// A one-atom `U64` tuple, as synthetic records use.
    pub fn single_u64(v: u64) -> Self {
        Self(vec![OrderingAtom::U64(v)])
    }

    /// The atoms, left to right.
    pub fn atoms(&self) -> &[OrderingAtom] {
        &self.0
    }

    /// For a one-atom `U64` tuple, the next value. `None` for other shapes or at `u64::MAX`.
    pub fn succ_u64(&self) -> Option<Self> {
        match self.0.as_slice() {
            [OrderingAtom::U64(v)] => Some(Self::single_u64(v.checked_add(1)?)),
            _ => None,
        }
    }
}

/// Last durably safe position. `None` means start of stream.
pub type LogicalCursor = Option<OrderingValue>;

/// True when `key` is strictly after `cursor` in traversal order.
pub fn is_after(cursor: &LogicalCursor, key: &OrderingValue) -> bool {
    match cursor {
        None => true,
        Some(c) => key > c,
    }
}

/// Hex encoding whose byte order matches [`OrderingValue`]'s order.
///
/// JSON (`[{"U64":10}]` before `[{"U64":9}]`) does not. Ledger range reads
/// use this key. Each atom is a tag (`I64` 0x01, `U64` 0x02, `Bytes` 0x03)
/// plus an order-preserving payload. A shorter tuple that is a prefix sorts
/// first, the same way a `Vec` does. Bytes escape `0x00` so the encoding
/// stays self-delimiting.
pub(crate) fn order_key(value: &OrderingValue) -> String {
    let mut raw = Vec::new();
    for atom in value.atoms() {
        push_atom(&mut raw, atom);
    }
    to_hex(&raw)
}

/// Inverse of [`order_key`]. `None` when `key` is not that encoding.
pub(crate) fn parse_order_key(key: &str) -> Option<OrderingValue> {
    let raw = from_hex(key)?;
    let mut atoms = Vec::new();
    let mut i = 0;
    while i < raw.len() {
        let (atom, next) = take_atom(&raw, i)?;
        atoms.push(atom);
        i = next;
    }
    OrderingValue::new(atoms).ok()
}

fn push_atom(out: &mut Vec<u8>, atom: &OrderingAtom) {
    match atom {
        OrderingAtom::I64(v) => {
            out.push(0x01);
            let mapped = (*v as u64) ^ (1u64 << 63);
            out.extend_from_slice(&mapped.to_be_bytes());
        }
        OrderingAtom::U64(v) => {
            out.push(0x02);
            out.extend_from_slice(&v.to_be_bytes());
        }
        OrderingAtom::Bytes(bytes) => {
            out.push(0x03);
            for byte in bytes {
                if *byte == 0x00 {
                    out.extend_from_slice(&[0x00, 0xFF]);
                } else {
                    out.push(*byte);
                }
            }
            out.extend_from_slice(&[0x00, 0x00]);
        }
    }
}

fn take_atom(raw: &[u8], mut i: usize) -> Option<(OrderingAtom, usize)> {
    let tag = *raw.get(i)?;
    i += 1;
    match tag {
        0x01 => {
            let bytes: [u8; 8] = raw.get(i..i + 8)?.try_into().ok()?;
            let mapped = u64::from_be_bytes(bytes) ^ (1u64 << 63);
            Some((OrderingAtom::I64(mapped as i64), i + 8))
        }
        0x02 => {
            let bytes: [u8; 8] = raw.get(i..i + 8)?.try_into().ok()?;
            Some((OrderingAtom::U64(u64::from_be_bytes(bytes)), i + 8))
        }
        0x03 => {
            let mut buf = Vec::new();
            while i < raw.len() {
                if raw[i] != 0x00 {
                    buf.push(raw[i]);
                    i += 1;
                    continue;
                }
                match raw.get(i + 1).copied() {
                    Some(0x00) => return Some((OrderingAtom::Bytes(buf), i + 2)),
                    Some(0xFF) => {
                        buf.push(0x00);
                        i += 2;
                    }
                    _ => return None,
                }
            }
            None
        }
        _ => None,
    }
}

fn to_hex(raw: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(raw.len() * 2);
    for byte in raw {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn from_hex(key: &str) -> Option<Vec<u8>> {
    if key.len() % 2 != 0 {
        return None;
    }
    let bytes = key.as_bytes();
    let mut out = Vec::with_capacity(key.len() / 2);
    let mut i = 0;
    while i < bytes.len() {
        let hi = hex_nibble(bytes[i])?;
        let lo = hex_nibble(bytes[i + 1])?;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Some(out)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lexicographic_order() {
        let a = OrderingValue::single_u64(1);
        let b = OrderingValue::single_u64(2);
        assert!(a < b);
        assert!(is_after(&None, &a));
        assert!(!is_after(&Some(b.clone()), &a));
        assert!(is_after(&Some(a), &b));
    }

    #[test]
    fn atom_same_variant_ordering() {
        assert!(OrderingAtom::I64(-1) < OrderingAtom::I64(0));
        assert!(OrderingAtom::U64(1) < OrderingAtom::U64(2));
        assert!(OrderingAtom::Bytes(b"a".to_vec()) < OrderingAtom::Bytes(b"b".to_vec()));
        assert_eq!(
            OrderingAtom::U64(5).partial_cmp(&OrderingAtom::U64(5)),
            Some(Ordering::Equal)
        );
    }

    #[test]
    fn atom_cross_variant_rank() {
        // I64 < U64 < Bytes
        assert!(OrderingAtom::I64(i64::MAX) < OrderingAtom::U64(0));
        assert!(OrderingAtom::U64(u64::MAX) < OrderingAtom::Bytes(vec![]));
        assert!(OrderingAtom::Bytes(vec![0]) > OrderingAtom::I64(0));
        assert!(OrderingAtom::Bytes(vec![0]) > OrderingAtom::U64(0));
    }

    #[test]
    fn ordering_value_new_rejects_empty() {
        let err = OrderingValue::new(vec![]).unwrap_err();
        assert!(matches!(err, CoreError::InvalidArgument(_)));
    }

    #[test]
    fn ordering_value_new_and_atoms() {
        let v = OrderingValue::new(vec![
            OrderingAtom::I64(1),
            OrderingAtom::U64(2),
            OrderingAtom::Bytes(b"x".to_vec()),
        ])
        .unwrap();
        assert_eq!(v.atoms().len(), 3);
        assert!(v < OrderingValue::new(vec![OrderingAtom::I64(2)]).unwrap());
    }

    #[test]
    fn succ_u64_happy_and_edge() {
        assert_eq!(
            OrderingValue::single_u64(41).succ_u64().unwrap(),
            OrderingValue::single_u64(42)
        );
        assert!(OrderingValue::single_u64(u64::MAX).succ_u64().is_none());
        assert!(
            OrderingValue::new(vec![OrderingAtom::I64(1)])
                .unwrap()
                .succ_u64()
                .is_none()
        );
        assert!(
            OrderingValue::new(vec![OrderingAtom::U64(1), OrderingAtom::U64(2)])
                .unwrap()
                .succ_u64()
                .is_none()
        );
    }

    #[test]
    fn is_after_equal_is_false() {
        let k = OrderingValue::single_u64(3);
        assert!(!is_after(&Some(k.clone()), &k));
    }

    #[test]
    fn order_key_sorts_like_the_value_and_round_trips() {
        let nine = OrderingValue::single_u64(9);
        let ten = OrderingValue::single_u64(10);
        assert!(order_key(&nine) < order_key(&ten));
        assert!(serde_json::to_string(&ten).unwrap() < serde_json::to_string(&nine).unwrap());
        let with_nul = OrderingValue::new(vec![OrderingAtom::Bytes(vec![b'a', 0, b'b'])]).unwrap();
        assert_eq!(parse_order_key(&order_key(&with_nul)), Some(with_nul));
        let signed = OrderingValue::new(vec![OrderingAtom::I64(-1)]).unwrap();
        let later = OrderingValue::new(vec![OrderingAtom::I64(1)]).unwrap();
        assert!(order_key(&signed) < order_key(&later));
        assert_eq!(parse_order_key(&order_key(&signed)), Some(signed));
    }
}
