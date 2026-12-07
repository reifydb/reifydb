// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::ArrayRef;
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::FieldRef;
use reifydb_value::{fragment::Fragment, value::container::varlen_array::get};

use super::*;
use crate::value::column::{factory, factory::utf8, nulls::with_nulls};

#[test]
fn test_from_utf8() {
	let strings = vec!["Hello".to_string(), "World".to_string()];
	let container = utf8("x", strings);

	let result = to_blob(&ColumnView::try_from(&container).unwrap(), Fragment::testing_empty).unwrap();

	match ColumnView::try_from(&result).unwrap().data {
		ViewData::Blob {
			container,
			..
		} => {
			assert_eq!(get(container, 0), Some(b"Hello".as_slice()));
			assert_eq!(get(container, 1), Some(b"World".as_slice()));
		}
		_ => panic!("Expected BLOB column data"),
	}
}

#[test]
fn test_unsupported() {
	let ints = vec![42i32];
	let bitvec = BooleanBuffer::new_set(1);
	let container = masked(factory::int32("x", ints), bitvec);

	let result = to_blob(&ColumnView::try_from(&container).unwrap(), Fragment::testing_empty);
	assert!(result.is_err());
}

fn masked(column: (FieldRef, ArrayRef), bitvec: impl Into<BooleanBuffer>) -> (FieldRef, ArrayRef) {
	let bitvec = bitvec.into();
	match bitvec.has_false() {
		true => with_nulls(column, NullBuffer::new(bitvec)).unwrap(),
		false => column,
	}
}
