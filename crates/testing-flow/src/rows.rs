// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::Row,
};
use reifydb_core::value::rows::typed_column;
use reifydb_routine_abi::value_call::rows_layout;
use reifydb_testing_sdk::laid::assert_declared_optional;
use reifydb_value::value::{
	Value,
	decimal::unscaled::DECIMAL128_MAX_PRECISION,
	enum_variant::EnumVariant,
	value_type::{ValueType, field::FieldType},
};
use smallvec::SmallVec;

pub fn layout_of(columns: &[(&str, ValueType)]) -> RowLayout {
	RowLayout::overlay(columns.iter().map(|(name, value_type)| {
		(
			name.to_string(),
			FieldType {
				value_type: Some(value_type.clone()),
				..FieldType::default()
			},
		)
	}))
	.unwrap()
}

pub fn rows_of(layout: &RowLayout, rows: Vec<Vec<(&str, Value)>>) -> Vec<Row> {
	let rows = rows_of_unchecked(layout, rows);
	assert_declared_optional(layout, &rows);
	rows
}

pub fn rows_of_unchecked(layout: &RowLayout, rows: Vec<Vec<(&str, Value)>>) -> Vec<Row> {
	rows.into_iter()
		.map(|named| {
			let mut values: Vec<Option<Value>> = vec![None; layout.columns().len()];
			for (name, value) in named {
				let index = layout
					.position(name)
					.unwrap_or_else(|| panic!("column {name} is not in the layout"));
				values[index] = Some(value);
			}
			let values = values
				.into_iter()
				.zip(layout.columns())
				.map(|(value, column)| {
					value.unwrap_or_else(|| panic!("row has no value for column {}", column.name))
				})
				.collect();
			Row::new(SmallVec::new(), values)
		})
		.collect()
}

pub fn sparse_rows_of(layout: &RowLayout, rows: Vec<Vec<(&str, Value)>>) -> Vec<Row> {
	let rows: Vec<Row> = rows
		.into_iter()
		.map(|named| {
			let mut values: Vec<Value> = vec![Value::none(); layout.columns().len()];
			for (name, value) in named {
				let index = layout
					.position(name)
					.unwrap_or_else(|| panic!("column {name} is not in the layout"));
				values[index] = value;
			}
			Row::new(SmallVec::new(), values.into())
		})
		.collect();
	assert_declared_optional(layout, &rows);
	rows
}

pub fn row_values(layout: &RowLayout, rows: &[Row], name: &str) -> Vec<Value> {
	let layout = rows_layout(layout, rows).unwrap();
	let column = layout
		.columns()
		.iter()
		.find(|column| column.name == name)
		.unwrap_or_else(|| panic!("column {name} is not in the layout"));
	rows.iter().map(|row| row.value(column.slot)).collect()
}

pub fn normalized_columns(layout: &RowLayout, rows: &[Row]) -> Vec<(String, Vec<Value>)> {
	typed_columns(layout, rows).into_iter().map(|(name, _, values)| (name, values)).collect()
}

pub fn typed_columns(layout: &RowLayout, rows: &[Row]) -> Vec<(String, ValueType, Vec<Value>)> {
	let layout = rows_layout(layout, rows).unwrap();
	layout.user_columns()
		.map(|column| {
			let (value_type, values) = normalized_column(column, rows);
			(column.name.clone(), value_type, values)
		})
		.collect()
}

fn normalized_column(column: &LayoutColumn, rows: &[Row]) -> (ValueType, Vec<Value>) {
	let declared = column.field_type.value_type.clone().unwrap_or(ValueType::Any);
	let enum_name = match declared.inner_type() {
		ValueType::Enum(name) => Some(name.clone()),
		_ => None,
	};
	let stored: Vec<Value> = rows
		.iter()
		.map(|row| match row.value(column.slot) {
			Value::Enum(variant) => Value::Utf8(variant.variant),
			other => other,
		})
		.collect();
	let resolved = match (&enum_name, declared.inner_type()) {
		(Some(_), _) => match declared.is_option() {
			true => ValueType::Option(Box::new(ValueType::Utf8)),
			false => ValueType::Utf8,
		},
		(None, ValueType::Any) => match any_column_type(column, &stored) {
			Some(resolved) => resolved,
			None => {
				return (ValueType::Any, stored.into_iter().map(|_| Value::none()).collect());
			}
		},
		(None, _) => declared.clone(),
	};
	let (field_type, values) = typed_column(Some(resolved.clone()), stored, |row, expected, found| {
		panic!("column {} row {row} holds a {found} value, the column is {expected}", column.name)
	})
	.unwrap();
	if let (
		ValueType::Decimal {
			..
		},
		Some(built),
	) = (declared.inner_type(), field_type.value_type.as_ref())
		&& built.inner_type() != declared.inner_type()
	{
		panic!(
			"a user column reads: column {} holds arrow type {}, but its field says {}",
			column.name,
			decimal_arrow_type(built.inner_type()),
			decimal_arrow_type(declared.inner_type())
		);
	}
	let built = field_type.value_type.clone().unwrap_or(resolved);
	let declared_type = match declared.inner_type() {
		ValueType::Any => built,
		ValueType::Enum(name) => match declared.is_option() {
			true => ValueType::Option(Box::new(ValueType::Enum(name.clone()))),
			false => ValueType::Enum(name.clone()),
		},
		_ => declared.clone(),
	};
	let value_type = match values.iter().any(|value| matches!(value, Value::None { .. })) {
		true => match declared_type {
			ValueType::Option(_) | ValueType::Any => declared_type,
			bare => panic!("column {} is declared {bare} but holds none", column.name),
		},
		false => declared_type,
	};
	let values = match enum_name {
		Some(name) => values
			.into_iter()
			.map(|value| match value {
				Value::Utf8(variant) => Value::Enum(EnumVariant::new(name.clone(), variant)),
				_ => Value::none_of(ValueType::Enum(name.clone())),
			})
			.collect(),
		None => values,
	};
	(value_type, values)
}

fn any_column_type(column: &LayoutColumn, stored: &[Value]) -> Option<ValueType> {
	let mut found: Option<ValueType> = None;
	let mut optional = false;
	for value in stored {
		if matches!(value, Value::None { .. }) {
			optional = true;
			continue;
		}
		let value_type = value.get_type();
		match &found {
			None => found = Some(value_type),
			Some(known) if *known == value_type => {}
			Some(known) => {
				panic!("column {} declared any holds {} and {} values", column.name, known, value_type)
			}
		}
	}
	found.map(|value_type| match optional {
		true if value_type != ValueType::Any => ValueType::Option(Box::new(value_type)),
		true => value_type,
		false => value_type,
	})
}

fn decimal_arrow_type(value_type: &ValueType) -> String {
	let ValueType::Decimal {
		precision,
		scale,
	} = value_type
	else {
		unreachable!("only decimal columns widen")
	};
	let width = match precision.value() <= DECIMAL128_MAX_PRECISION {
		true => 128,
		false => 256,
	};
	format!("Decimal{width}({}, {})", precision.value(), scale.value())
}
