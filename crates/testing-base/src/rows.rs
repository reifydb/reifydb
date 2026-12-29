// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout, rows_layout},
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_model::value::rows::typed_column;
use reifydb_value::{
	fragment::Fragment,
	value::{
		Value,
		decimal::unscaled::DECIMAL128_MAX_PRECISION,
		enum_variant::EnumVariant,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};
use smallvec::SmallVec;

pub fn layout_of(columns: &[(&str, TypeSpec)]) -> RowLayout {
	RowLayout::overlay(columns.iter().map(|(name, type_spec)| {
		(name.to_string(), column_field_type(type_spec.value_type.clone(), type_spec.optional))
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

pub fn value_rows(values: Vec<Vec<Value>>) -> (Vec<Row>, Vec<RowSlot>) {
	let width = values.first().map_or(0, Vec::len);
	let slots = (0..width).map(|index| RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())).collect();
	let rows = values.into_iter().map(|values| Row::new(SmallVec::new(), values.into())).collect();
	(rows, slots)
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

pub fn typed_columns(layout: &RowLayout, rows: &[Row]) -> Vec<(String, FieldType, Vec<Value>)> {
	let layout = rows_layout(layout, rows).unwrap();
	layout.user_columns()
		.map(|column| {
			let (field_type, values) = normalized_column(column, rows);
			(column.name.clone(), field_type, values)
		})
		.collect()
}

fn normalized_column(column: &LayoutColumn, rows: &[Row]) -> (FieldType, Vec<Value>) {
	let declared = &column.field_type.value_type;
	let declared_optional = column.field_type.optional;
	let enum_name = match declared {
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
	let resolved = match (&enum_name, declared) {
		(Some(_), _) => TypeSpec {
			value_type: ValueType::Utf8,
			optional: declared_optional,
		},
		(None, ValueType::Any) => match any_column_type(column, &stored) {
			Some(resolved) => resolved,
			None => {
				let optional = declared_optional || stored.iter().any(Value::is_none);
				return (
					column_field_type(ValueType::Any, optional),
					stored.into_iter().map(|_| Value::none()).collect(),
				);
			}
		},
		(None, _) => TypeSpec {
			value_type: declared.clone(),
			optional: declared_optional,
		},
	};
	let (field_type, values) =
		typed_column(Some(resolved), stored, &|| Fragment::internal(&column.name), |row, expected, found| {
			panic!("column {} row {row} holds a {found} value, the column is {expected}", column.name)
		})
		.unwrap();
	let built = field_type.value_type;
	if let (
		ValueType::Decimal {
			..
		},
		built @ ValueType::Decimal {
			..
		},
	) = (declared, &built)
		&& built != declared
	{
		panic!(
			"a user column reads: column {} holds arrow type {}, but its field says {}",
			column.name,
			decimal_arrow_type(built),
			decimal_arrow_type(declared)
		);
	}
	let (declared_type, optional) = match declared {
		ValueType::Any => (built, field_type.optional),
		ValueType::Enum(name) => (ValueType::Enum(name.clone()), declared_optional),
		_ => (declared.clone(), declared_optional),
	};
	if !optional && values.iter().any(Value::is_none) {
		panic!("column {} is declared {declared_type} but holds none", column.name);
	}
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
	(column_field_type(declared_type, optional), values)
}

fn column_field_type(value_type: ValueType, optional: bool) -> FieldType {
	FieldType {
		value_type,
		optional,
		bytes_max: None,
		dictionary_id: None,
		sumtype: None,
		none_only: false,
	}
}

fn any_column_type(column: &LayoutColumn, stored: &[Value]) -> Option<TypeSpec> {
	let mut found: Option<ValueType> = None;
	let mut optional = column.field_type.optional;
	for value in stored {
		if value.is_none() {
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
	found.map(|value_type| TypeSpec {
		value_type,
		optional,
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

pub fn assert_declared_optional(layout: &RowLayout, rows: &[Row]) {
	let layout = rows_layout(layout, rows).unwrap_or_else(|err| panic!("rows read through their layout: {err:?}"));
	for column in layout.columns().iter().filter(|column| !column.name.starts_with('#')) {
		if column.field_type.optional {
			continue;
		}
		let value_type = &column.field_type.value_type;
		for (index, row) in rows.iter().enumerate() {
			if holds_slot(row, column.slot) && matches!(row.value(column.slot), Value::None { .. }) {
				panic!("column {} is declared {value_type} but row {index} holds none", column.name);
			}
		}
	}
}

fn holds_slot(row: &Row, slot: RowSlot) -> bool {
	match slot {
		RowSlot::Overlay(index) => usize::from(index) < row.overlay().len(),
		RowSlot::Base {
			base,
			index,
		} => row.bases()
			.get(usize::from(base))
			.is_some_and(|base| usize::from(index) < base.shape().field_count()),
		RowSlot::Header {
			base,
			..
		} => row.bases().get(usize::from(base)).is_some(),
	}
}
