// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod from_shape {}

mod from_column {
	use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
	use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

	use crate::{
		interface::catalog::{
			column::{Column, ColumnIndex},
			id::column::ColumnId,
		},
		row::row_shape_from_columns,
	};

	fn make_column(id: u64, name: &str, ty: ValueType, index: u8) -> Column {
		Column {
			id: ColumnId(id),
			name: name.to_string(),
			constraint: TypeConstraint::unconstrained(ty),
			properties: vec![],
			index: ColumnIndex(index),
			auto_increment: false,
			dictionary_id: None,
		}
	}

	#[test]
	fn test_from_column_single_field() {
		let columns = vec![make_column(1, "id", ValueType::Int64, 0)];

		let shape = row_shape_from_columns(RowFamily::Table, columns.as_slice());

		assert_eq!(shape.fields().len(), 1);
		assert_eq!(shape.fields()[0].name, "id");
		assert_eq!(shape.fields()[0].constraint.get_type(), ValueType::Int64);
	}

	#[test]
	fn test_from_column_multiple_fields() {
		let columns = vec![
			make_column(1, "a", ValueType::Int8, 0),
			make_column(2, "b", ValueType::Int16, 1),
			make_column(3, "c", ValueType::Int32, 2),
		];

		let shape = row_shape_from_columns(RowFamily::Table, columns.as_slice());

		assert_eq!(shape.fields().len(), 3);
		assert_eq!(shape.fields()[0].name, "a");
		assert_eq!(shape.fields()[0].constraint.get_type(), ValueType::Int8);
		assert_eq!(shape.fields()[1].name, "b");
		assert_eq!(shape.fields()[1].constraint.get_type(), ValueType::Int16);
		assert_eq!(shape.fields()[2].name, "c");
		assert_eq!(shape.fields()[2].constraint.get_type(), ValueType::Int32);
	}

	#[test]
	fn test_from_column_preserves_field_order() {
		let columns = vec![
			make_column(1, "first", ValueType::Utf8, 0),
			make_column(2, "second", ValueType::Int32, 1),
			make_column(3, "third", ValueType::Bool, 2),
		];

		let shape = row_shape_from_columns(RowFamily::Table, columns.as_slice());

		assert_eq!(shape.fields()[0].name, "first");
		assert_eq!(shape.fields()[0].constraint.get_type(), ValueType::Utf8);
		assert_eq!(shape.fields()[1].name, "second");
		assert_eq!(shape.fields()[1].constraint.get_type(), ValueType::Int32);
		assert_eq!(shape.fields()[2].name, "third");
		assert_eq!(shape.fields()[2].constraint.get_type(), ValueType::Bool);
	}

	#[test]
	fn test_from_column_equivalence_with_direct_construction() {
		let columns = vec![
			make_column(1, "f0", ValueType::Uint8, 0),
			make_column(2, "f1", ValueType::Uint16, 1),
			make_column(3, "f2", ValueType::Uint32, 2),
			make_column(4, "f3", ValueType::Uint64, 3),
			make_column(5, "f4", ValueType::Uint128, 4),
		];

		let shape_from_columns = row_shape_from_columns(RowFamily::Table, columns.as_slice());
		let shape_direct = RowShape::new(
			RowFamily::Table,
			vec![
				RowShapeField::unconstrained("f0", ValueType::Uint8),
				RowShapeField::unconstrained("f1", ValueType::Uint16),
				RowShapeField::unconstrained("f2", ValueType::Uint32),
				RowShapeField::unconstrained("f3", ValueType::Uint64),
				RowShapeField::unconstrained("f4", ValueType::Uint128),
			],
		);

		assert_eq!(shape_from_columns.fields().len(), shape_direct.fields().len());
		assert_eq!(shape_from_columns.fingerprint(), shape_direct.fingerprint());

		for (i, (from_columns, direct)) in
			shape_from_columns.fields().iter().zip(shape_direct.fields().iter()).enumerate()
		{
			assert_eq!(from_columns.name, direct.name, "name mismatch at field {}", i);
			assert_eq!(from_columns.constraint, direct.constraint, "constraint mismatch at field {}", i);
			assert_eq!(from_columns.offset, direct.offset, "offset mismatch at field {}", i);
			assert_eq!(from_columns.size, direct.size, "size mismatch at field {}", i);
		}
	}

	#[test]
	fn test_from_column_empty() {
		let columns: Vec<Column> = vec![];

		let shape = row_shape_from_columns(RowFamily::Table, columns.as_slice());

		assert_eq!(shape.fields().len(), 0);
	}

	#[test]
	fn test_from_column_nine_fields() {
		let columns = vec![
			make_column(1, "f0", ValueType::Bool, 0),
			make_column(2, "f1", ValueType::Int8, 1),
			make_column(3, "f2", ValueType::Int16, 2),
			make_column(4, "f3", ValueType::Int32, 3),
			make_column(5, "f4", ValueType::Int64, 4),
			make_column(6, "f5", ValueType::Uint8, 5),
			make_column(7, "f6", ValueType::Uint16, 6),
			make_column(8, "f7", ValueType::Uint32, 7),
			make_column(9, "f8", ValueType::Uint64, 8),
		];

		let shape = row_shape_from_columns(RowFamily::Table, columns.as_slice());

		assert_eq!(shape.fields().len(), 9);
		for (i, field) in shape.fields().iter().enumerate() {
			assert_eq!(field.name, format!("f{}", i));
		}
	}
}
