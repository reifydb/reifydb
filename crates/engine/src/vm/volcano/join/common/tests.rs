// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{RowOverlayIndex, RowSlot},
};
use reifydb_flow::time_domain::JoinTime;
use reifydb_rql_evaluate::tree::row::overlay_row;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};

use super::{JoinMode, JoinShape};

fn column(name: &str, value_type: ValueType, slot: RowSlot) -> LayoutColumn {
	LayoutColumn {
		name: name.to_string(),
		field_type: FieldType::from(value_type),
		slot,
	}
}

fn left_layout() -> RowLayout {
	RowLayout::new(vec![
		column(
			"id",
			ValueType::Int32,
			RowSlot::Base {
				base: 0,
				index: 0,
			},
		),
		column(SystemColumn::RowNumbers.name(), ValueType::Uint64, overlay_slot(0)),
	])
}

fn right_layout() -> RowLayout {
	RowLayout::new(vec![
		column(
			"id",
			ValueType::Int32,
			RowSlot::Base {
				base: 0,
				index: 0,
			},
		),
		column("name", ValueType::Utf8, overlay_slot(0)),
	])
}

fn alias() -> Option<Fragment> {
	Some(Fragment::internal("r"))
}

#[test]
fn an_inner_join_addresses_the_right_side_after_the_left_bases_and_overlay() {
	// Right slots not shifted past the left bases and overlay read left values under right names.
	let shape = JoinShape::new(&left_layout(), &right_layout(), &alias(), &[], JoinMode::Inner, JoinTime::Newer)
		.unwrap();
	let slots: Vec<(&str, RowSlot)> =
		shape.layout().columns().iter().map(|column| (column.name.as_str(), column.slot)).collect();

	assert_eq!(
		slots,
		vec![
			(
				"id",
				RowSlot::Base {
					base: 0,
					index: 0
				}
			),
			(
				"r_id",
				RowSlot::Base {
					base: 1,
					index: 0
				}
			),
			("r_name", overlay_slot(1)),
			("#rownum", overlay_slot(2)),
		],
		"right bases follow the left base, right overlay follows the left overlay, the fresh row number comes last"
	);
	assert_eq!(
		shape.condition().position("r.name"),
		Some(2),
		"the ON layout must name right columns by alias.column"
	);
}

#[test]
fn a_left_join_types_right_columns_optional_and_fills_typed_nones_when_unmatched() {
	// An unmatched left row must give typed nones in right columns that are optional at compile, never untyped or
	// dropped values.
	let left = RowLayout::overlay([
		("id".to_string(), FieldType::from(ValueType::Int32)),
		(SystemColumn::RowNumbers.name().to_string(), FieldType::from(ValueType::Uint64)),
	])
	.unwrap();
	let right = RowLayout::overlay([("name".to_string(), FieldType::from(ValueType::Utf8))]).unwrap();
	let shape = JoinShape::new(&left, &right, &alias(), &[], JoinMode::Left, JoinTime::Newer).unwrap();
	let name = &shape.layout().columns()[1];

	assert_eq!(name.name, "r_name");
	assert_eq!(
		(&name.field_type.value_type, name.field_type.optional),
		(&ValueType::Utf8, true),
		"a left join's right column must be optional at compile, not upgraded per row"
	);

	let joined = shape.join(&overlay_row([Value::Int32(7), Value::Uint64(40)]), None, 3).unwrap();
	let values = shape.layout().values(&joined);

	assert_eq!(
		values.into_vec(),
		vec![Value::Int32(7), Value::none_of(ValueType::Utf8), Value::Uint64(3)],
		"an unmatched left row keeps its values, reads a typed none on the right and takes the fresh row number"
	);
}

#[test]
fn a_joined_row_takes_the_given_row_number_not_the_left_one() {
	// Keeping the left #rownum instead of the emitted count repeats or skips joined row numbers.
	let left = RowLayout::overlay([
		("id".to_string(), FieldType::from(ValueType::Int32)),
		(SystemColumn::RowNumbers.name().to_string(), FieldType::from(ValueType::Uint64)),
	])
	.unwrap();
	let right = RowLayout::overlay([("name".to_string(), FieldType::from(ValueType::Utf8))]).unwrap();
	let shape = JoinShape::new(&left, &right, &alias(), &[], JoinMode::Inner, JoinTime::Newer).unwrap();

	let joined = shape
		.join(
			&overlay_row([Value::Int32(1), Value::Uint64(99)]),
			Some(&overlay_row([Value::Utf8("a".to_string())])),
			5,
		)
		.unwrap();

	assert_eq!(
		shape.layout().values(&joined).into_vec(),
		vec![Value::Int32(1), Value::Utf8("a".to_string()), Value::Uint64(5)],
		"the joined row must carry the right value and the row number the node counted"
	);
}

fn overlay_slot(index: usize) -> RowSlot {
	RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
}
