// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use postcard::{from_bytes, to_allocvec};

use super::*;
use crate::value::{
	decimal::Decimal,
	value_type::{
		interned::{TypeEntry, TypeRef},
		type_spec::TypeSpec,
	},
};

const LONG: [u8; INLINE_CAP + 1] = [7u8; INLINE_CAP + 1];

#[test]
fn bytes_round_trip_inline_and_shared() {
	// The inline cap must never cut or pad the bytes, otherwise two partitions merge.
	for len in [0, 1, INLINE_CAP - 1, INLINE_CAP, INLINE_CAP + 1, 200] {
		let bytes: Vec<u8> = (0..len).map(|i| i as u8).collect();
		let partition = Partition::from_encoded(&bytes);
		assert_eq!(partition.as_bytes(), bytes.as_slice());
		assert_eq!(matches!(partition, Partition::Shared(_)), len > INLINE_CAP, "len {len}");
	}
}

#[test]
fn trailing_zero_bytes_are_part_of_the_partition() {
	// The inline buffer is zero padded, so equality must use the length and never the whole buffer.
	let short = Partition::from_encoded(&[1]);
	let padded = Partition::from_encoded(&[1, 0]);
	assert_ne!(short, padded);
	assert!(short < padded);
	let mut seen = HashSet::new();
	seen.insert(short);
	assert!(!seen.contains(&padded));
}

#[test]
fn order_is_the_byte_order_across_inline_and_shared() {
	// Keys embed the bytes, so the type's order must match memcmp even when one side is shared.
	let mut long_low = LONG.to_vec();
	long_low[0] = 1;
	let ordered = [
		Partition::EMPTY,
		Partition::from_encoded(&[0]),
		Partition::from_encoded(&long_low),
		Partition::from_encoded(&[7]),
		Partition::from_encoded(&LONG[..INLINE_CAP]),
		Partition::from_encoded(&LONG),
		Partition::from_encoded(&[8]),
		Partition::PAST_EVERY_ENCODING,
	];
	for pair in ordered.windows(2) {
		assert!(pair[0] < pair[1], "{:?} must sort before {:?}", pair[0], pair[1]);
		assert!(pair[0].as_bytes() < pair[1].as_bytes());
	}
}

#[test]
fn empty_is_the_default_and_the_only_empty_partition() {
	assert!(Partition::EMPTY.is_empty());
	assert_eq!(Partition::default(), Partition::from_encoded(&[]));
	// A zero byte is a real encoding, so it must never count as empty.
	assert!(!Partition::from_encoded(&[0]).is_empty());
}

#[test]
fn serde_round_trips_inline_and_shared() {
	// A lossy wire form must never reach a key, so both representations are checked byte for byte.
	for bytes in [&[][..], &[0, 0xff, 0][..], &LONG[..]] {
		let partition = Partition::from_encoded(bytes);
		let wire = to_allocvec(&partition).unwrap();
		let back: Partition = from_bytes(&wire).unwrap();
		assert_eq!(back.as_bytes(), bytes);
	}
}

#[test]
fn debug_prints_the_bytes_as_hex() {
	// Logs and claim tokens read this form, so a byte must never lose its leading zero.
	assert_eq!(format!("{:?}", Partition::from_encoded(&[0x00, 0x0a, 0xff])), "Partition(000aff)");
}

fn hash_key(value: &Value) -> Vec<u8> {
	extend_hash_key(value, Vec::new())
}

#[test]
fn equal_decimals_of_different_precision_share_a_hash_key() {
	// Decimal equality ignores precision, so a precision in the hash key must never split equal values.
	let narrow = Decimal::parse("1.5").unwrap().fits(2, 1).unwrap();
	let wide = Decimal::parse("1.5").unwrap().fits(20, 1).unwrap();
	assert_ne!(narrow.precision(), wide.precision());
	assert_eq!(hash_key(&Value::Decimal(narrow)), hash_key(&Value::Decimal(wide)));
}

#[test]
fn equal_containers_of_decimals_of_different_precision_share_a_hash_key() {
	// Composite equality ignores the type ref and nested precision, so neither must reach the hash key.
	let decimal =
		|text: &str, precision: u8| Value::Decimal(Decimal::parse(text).unwrap().fits(precision, 1).unwrap());
	let spec = |value: &Value| TypeSpec::bare(value.get_type());
	let list = |item: Value| {
		let element = TypeRef::of(TypeEntry::Spec(spec(&item)));
		Value::List(vec![item], element)
	};
	let record = |item: Value| {
		let fields = TypeRef::of(TypeEntry::Fields(vec![("a".to_string(), spec(&item))]));
		Value::Record(vec![("a".to_string(), item)], fields)
	};
	let tuple = |item: Value| {
		let elements = TypeRef::of(TypeEntry::Elements(vec![spec(&item)]));
		Value::Tuple(vec![item], elements)
	};
	let (narrow, wide) = (decimal("1.5", 2), decimal("1.5", 20));
	assert_ne!(narrow.get_type(), wide.get_type());
	let wraps: [&dyn Fn(Value) -> Value; 3] = [&list, &record, &tuple];
	for wrap in wraps {
		let (left, right) = (wrap(narrow.clone()), wrap(wide.clone()));
		assert_eq!(left, right);
		assert_eq!(hash_key(&left), hash_key(&right));
		assert_ne!(hash_key(&wrap(narrow.clone())), hash_key(&wrap(decimal("2.5", 2))));
	}
}
