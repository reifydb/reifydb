// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::sort::SortDirection;

#[test]
fn test_single_field_int() {
	let layout = IndexShape::new(&[ValueType::Int32], &[SortDirection::Asc]).unwrap();

	assert_eq!(layout.bitvec_size, 1);
	assert_eq!(layout.fields.len(), 1);
	assert_eq!(layout.fields[0].offset, 4);
	assert_eq!(layout.fields[0].value, ValueType::Int32);
	assert_eq!(layout.fields[0].direction, SortDirection::Asc);
	assert_eq!(layout.alignment, 4);
	assert_eq!(layout.total_size, 8);
}

#[test]
fn test_multiple_fields_mixed_directions() {
	let layout = IndexShape::new(
		&[ValueType::Int32, ValueType::Int64, ValueType::Uint64],
		&[SortDirection::Desc, SortDirection::Asc, SortDirection::Asc],
	)
	.unwrap();

	assert_eq!(layout.bitvec_size, 1);
	assert_eq!(layout.fields.len(), 3);

	assert_eq!(layout.fields[0].value, ValueType::Int32);
	assert_eq!(layout.fields[0].direction, SortDirection::Desc);

	assert_eq!(layout.fields[1].value, ValueType::Int64);
	assert_eq!(layout.fields[1].direction, SortDirection::Asc);

	assert_eq!(layout.fields[2].value, ValueType::Uint64);
	assert_eq!(layout.fields[2].direction, SortDirection::Asc);

	assert_eq!(layout.alignment, 8);
}

#[test]
fn test_reject_variable_length_types() {
	let result = IndexShape::new(&[ValueType::Int32, ValueType::Utf8], &[SortDirection::Asc, SortDirection::Asc]);
	assert!(result.is_err());

	let result = IndexShape::new(&[ValueType::Blob], &[SortDirection::Desc]);
	assert!(result.is_err());
}

#[test]
fn test_allocate_key() {
	let layout = IndexShape::new(&[ValueType::Bool, ValueType::Int32], &[SortDirection::Asc, SortDirection::Desc])
		.unwrap();

	let key = layout.allocate_key();
	assert_eq!(key.len(), layout.total_size);

	for byte in key.as_slice() {
		assert_eq!(*byte, 0);
	}
}
