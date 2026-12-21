// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::cell::Cell;

use reifydb_codec::row::{
	shape::{RowFamily, RowShape, RowShapeField},
	wire::encode_shape,
};
use reifydb_sdk::flow::operator::extern_c::binding::marshal::StoredShapes;
use reifydb_value::value::value_type::ValueType;

fn shape(fields: Vec<RowShapeField>) -> RowShape {
	RowShape::new(RowFamily::Table, fields)
}

#[test]
fn two_equal_shapes_in_separate_allocations_share_one_entry() {
	// keying by allocation instead of value would re-encode the shape for every batch
	let mut shapes = StoredShapes::new();
	let first = shape(vec![RowShapeField::of("id", ValueType::Int64)]);
	let equal = shape(vec![RowShapeField::of("id", ValueType::Int64)]);

	let a = shapes.index_of(&first, |_| true).unwrap();
	let b = shapes.index_of(&equal, |_| panic!("a known shape must not be checked again")).unwrap();

	assert_eq!(a, Some(0));
	assert_eq!(b, a);
	assert_eq!(shapes.encoded(0), encode_shape(&first).unwrap().as_slice());
}

#[test]
fn shapes_differing_only_in_optionality_get_separate_entries() {
	// the accept check looks at name and type only, so the cache key must still tell the defined bits apart
	let mut shapes = StoredShapes::new();
	let bare = shape(vec![RowShapeField::of("id", ValueType::Int64)]);
	let optional = shape(vec![RowShapeField::optional_of("id", ValueType::Int64)]);

	let a = shapes.index_of(&bare, |_| true).unwrap();
	let b = shapes.index_of(&optional, |_| true).unwrap();

	assert_ne!(a, b);
	assert_eq!(shapes.encoded(b.unwrap()), encode_shape(&optional).unwrap().as_slice());
}

#[test]
fn a_rejected_shape_is_remembered_and_never_checked_again() {
	// rechecking a rejected shape per row turns a cheap miss into a field walk on every row
	let mut shapes = StoredShapes::new();
	let rejected = shape(vec![RowShapeField::of("id", ValueType::Int64)]);
	let calls = Cell::new(0);

	let first = shapes
		.index_of(&rejected, |_| {
			calls.set(calls.get() + 1);
			false
		})
		.unwrap();
	let again = shapes
		.index_of(&shape(vec![RowShapeField::of("id", ValueType::Int64)]), |_| {
			calls.set(calls.get() + 1);
			true
		})
		.unwrap();

	assert_eq!(first, None);
	assert_eq!(again, None);
	assert_eq!(calls.get(), 1);
}

#[test]
fn two_families_over_the_same_fields_get_separate_entries() {
	// a shared entry hands one family's encoded header to rows of the other
	let mut shapes = StoredShapes::new();
	let fields = vec![RowShapeField::of("id", ValueType::Int64)];
	let table = RowShape::new(RowFamily::Table, fields.clone());
	let operator = RowShape::new(RowFamily::Operator, fields);

	let a = shapes.index_of(&table, |_| true).unwrap();
	let b = shapes.index_of(&operator, |_| true).unwrap();

	assert_ne!(a, b);
}
