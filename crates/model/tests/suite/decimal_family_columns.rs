// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId, registered::RegisteredRowShape},
	view::{Row, RowBase, RowSlot},
};
use reifydb_model::{internal_error, value::rows::typed_column};
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		row_number::RowNumber,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};
use smallvec::smallvec;

fn decimal(text: &str) -> Decimal {
	text.parse().unwrap()
}

#[test]
fn decoding_a_stored_row_keeps_precision_and_scale() {
	// Columns built from a stored row must carry the shape's declared type, not the default precision.
	let types = [ValueType::decimal(Precision::new(12), Scale::new(3))];
	let fields = ["d"].iter().zip(&types).map(|(name, ty)| RowShapeField::of(*name, ty.clone())).collect();
	let shape = RowShape::new(RowFamily::Table, fields);
	let mut encoded = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_table();
	shape.set_values(&mut encoded, &[Value::Decimal(decimal("1.25"))]).expect("test row value must encode");
	let layout = RowLayout::new(vec![LayoutColumn {
		name: "d".to_string(),
		field_type: FieldType {
			value_type: shape.fields()[0].constraint.get_type(),
			optional: false,
			bytes_max: None,
			dictionary_id: None,
			sumtype: None,
			none_only: false,
		},
		slot: RowSlot::Base {
			base: 0,
			index: 0,
		},
	}]);
	let row = Row::new(smallvec![RowBase::new(encoded.freeze().into(), shape, RowNumber(1))], smallvec![]);
	let user_columns: Vec<&LayoutColumn> = layout.user_columns().collect();
	assert_eq!(user_columns.len(), 1);
	for (index, ty) in types.iter().enumerate() {
		assert_eq!(&user_columns[index].field_type.value_type, ty);
	}
	assert_eq!(layout.values(&row)[0].to_string(), "1.250");
}

#[test]
fn a_none_survives_when_a_later_value_widens_the_builder() {
	// Widening rebuilds the decimal storage; a none before it must not turn into a zero.
	for wide in ["123.456", "1234567890123456789012345678901234567890.5"] {
		let (_, column) = typed_column(
			Some(TypeSpec::bare(ValueType::decimal(Precision::new(2), Scale::new(1)))),
			vec![Value::Decimal(decimal("1.5")), Value::none(), Value::Decimal(decimal(wide))],
			&|| Fragment::internal("none"),
			|row, declared, found| {
				internal_error!("row {} is a {}, the column is {}", row, found, declared)
			},
		)
		.unwrap();

		assert_eq!(column.len(), 3, "widening to {wide}");
		assert!(!matches!(column[0], Value::None { .. }), "widening to {wide}");
		assert!(matches!(column[1], Value::None { .. }), "widening to {wide}");
		assert!(!matches!(column[2], Value::None { .. }), "widening to {wide}");
		assert_eq!(column[0], Value::Decimal(decimal("1.5")), "widening to {wide}");
		assert!(matches!(column[1], Value::None { .. }), "widening to {wide}");
		assert_eq!(column[2], Value::Decimal(decimal(wide)), "widening to {wide}");
	}
}
