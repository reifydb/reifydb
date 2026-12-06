// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::ValueType;

use super::*;
use crate::{sort::SortDirection, value::index::shape::IndexShape};

#[test]
fn test_start_end() {
	let layout = IndexShape::new(&[ValueType::Uint64], &[SortDirection::Asc]).unwrap();

	let mut key1 = layout.allocate_key();
	layout.set_u64(&mut key1, 0, 100u64);

	let mut key2 = layout.allocate_key();
	layout.set_u64(&mut key2, 0, 200u64);

	let range = EncodedIndexKeyRange::start_end(Some(key1.clone()), Some(key2.clone()));

	match &range.start {
		Bound::Included(k) => {
			assert_eq!(k.as_slice(), key1.as_slice())
		}
		_ => panic!("Expected Included start bound"),
	}

	match &range.end {
		Bound::Excluded(k) => {
			assert_eq!(k.as_slice(), key2.as_slice())
		}
		_ => panic!("Expected Excluded end bound"),
	}
}

#[test]
fn test_unbounded() {
	let range = EncodedIndexKeyRange::start_end(None, None);
	assert!(matches!(range.start, Bound::Unbounded));
	assert!(matches!(range.end, Bound::Unbounded));
}

#[test]
fn test_prefix() {
	let prefix = &[0x12, 0x34];
	let range = EncodedIndexKeyRange::prefix(prefix);

	match &range.start {
		Bound::Included(k) => assert_eq!(k.as_slice(), prefix),
		_ => panic!("Expected Included start bound"),
	}

	match &range.end {
		Bound::Excluded(k) => {
			assert_eq!(k.as_slice(), &[0x12, 0x35])
		}
		_ => panic!("Expected Excluded end bound"),
	}
}

#[test]
fn test_prefix_with_ff() {
	let prefix = &[0x12, 0xff];
	let range = EncodedIndexKeyRange::prefix(prefix);

	match &range.start {
		Bound::Included(k) => assert_eq!(k.as_slice(), prefix),
		_ => panic!("Expected Included start bound"),
	}

	match &range.end {
		Bound::Excluded(k) => assert_eq!(k.as_slice(), &[0x13]),
		_ => panic!("Expected Excluded end bound"),
	}
}

#[test]
fn test_prefix_all_ff() {
	let prefix = &[0xff, 0xff];
	let range = EncodedIndexKeyRange::prefix(prefix);

	match &range.start {
		Bound::Included(k) => assert_eq!(k.as_slice(), prefix),
		_ => panic!("Expected Included start bound"),
	}

	assert!(matches!(range.end, Bound::Unbounded));
}

#[test]
fn test_to_encoded_key_range() {
	let layout = IndexShape::new(&[ValueType::Uint64], &[SortDirection::Asc]).unwrap();

	let mut key = layout.allocate_key();
	layout.set_u64(&mut key, 0, 100u64);

	let index_range = EncodedIndexKeyRange::start_end(Some(key.clone()), None);
	let key_range = index_range.to_encoded_key_range();

	match &key_range.start {
		Bound::Included(k) => {
			assert_eq!(k.as_slice(), key.as_slice())
		}
		_ => panic!("Expected Included start bound"),
	}

	assert!(matches!(key_range.end, Bound::Unbounded));
}

#[test]
fn test_all() {
	let range = EncodedIndexKeyRange::all();
	assert!(matches!(range.start, Bound::Unbounded));
	assert!(matches!(range.end, Bound::Unbounded));
}
