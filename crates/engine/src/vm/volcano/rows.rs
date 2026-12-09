// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{internal_error, value::column::cast::cast_value};
use reifydb_evaluate::tree::row::overlay_row;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::{
		Value,
		decimal::widen::{integer_digits, widened_decimal},
		value_type::{ValueType, field::FieldType},
	},
};

pub(crate) fn typed_rows(columns: Vec<(String, FieldType, Vec<Value>)>) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let row_count = columns.first().map_or(0, |(_, _, values)| values.len());
	let mut rows: Vec<Vec<Value>> = (0..row_count).map(|_| Vec::with_capacity(columns.len())).collect();
	let mut fields = Vec::with_capacity(columns.len());
	for (name, field_type, values) in columns {
		for (row, value) in rows.iter_mut().zip(values) {
			row.push(value);
		}
		fields.push((name, field_type));
	}
	Ok((RowLayout::overlay(fields)?, rows.into_iter().map(overlay_row).collect()))
}

pub(crate) fn typed_column(
	declared: Option<ValueType>,
	values: Vec<Value>,
	mismatch: impl Fn(usize, &ValueType, &ValueType) -> ValueError,
) -> Result<(FieldType, Vec<Value>), ValueError> {
	let first = declared.or_else(|| values.iter().find(|value| !is_none(value)).map(Value::get_type));
	let Some(mut column) = first else {
		return Ok((FieldType::default(), values.into_iter().map(|_| Value::none()).collect()));
	};
	let mut optional = false;
	while let ValueType::Option(inner) = column {
		optional = true;
		column = *inner;
	}
	column = match column {
		ValueType::Enum(_) => return Err(internal_error!("an inline row column can not be an enum")),
		ValueType::Tuple(_) => ValueType::Any,
		other => other,
	};

	let mut held = 0u8;
	let mut stored = Vec::with_capacity(values.len());
	for (row, value) in values.into_iter().enumerate() {
		if is_none(&value) {
			optional = true;
			stored.push(None);
			continue;
		}
		let any_value = matches!(
			value,
			Value::Any(_) | Value::List(_) | Value::Record(_) | Value::Tuple(_) | Value::Type(_)
		);
		let any_column = matches!(column, ValueType::Any | ValueType::List(_) | ValueType::Record(_));
		let cell = match (value, &mut column) {
			(value, column) if any_value != any_column => {
				return Err(mismatch(row, column, &value.get_type()));
			}
			(value, column) if any_column => {
				let declared_type = (*column != ValueType::Any).then_some(&*column);
				let cell = match value {
					Value::Any(inner) => *inner,
					other => other,
				};
				Value::from_any_cell(cell, declared_type)
			}
			(
				Value::Decimal(decimal),
				ValueType::Decimal {
					precision,
					scale,
				},
			) => {
				if decimal.fits(precision.value(), scale.value()).is_none() {
					(*precision, *scale) = widened_decimal(*precision, *scale, held, &decimal);
				}
				held = held.max(integer_digits(&decimal));
				Value::Decimal(decimal)
			}
			(value, column) if value.get_type() == *column => value,
			(value, column) => return Err(mismatch(row, column, &value.get_type())),
		};
		stored.push(Some(cell));
	}

	let decimal = matches!(column, ValueType::Decimal { .. });
	let values = stored
		.into_iter()
		.map(|cell| match cell {
			None => Ok(Value::none_of(column.clone())),
			Some(value) if decimal => cast_value(value, &column),
			Some(value) => Ok(value),
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	let field_type = FieldType::from(match optional {
		true => ValueType::Option(Box::new(column)),
		false => column,
	});
	Ok((field_type, values))
}

pub(crate) fn records_rows(param: &str, records: &[Value]) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let Some(Value::Record(first_fields)) = records.first() else {
		return typed_rows(Vec::new());
	};
	let names: Vec<String> = first_fields.iter().map(|(name, _)| name.clone()).collect();

	let mut columns: Vec<Vec<Value>> = names.iter().map(|_| Vec::with_capacity(records.len())).collect();
	for (row, record) in records.iter().enumerate() {
		let Value::Record(fields) = record else {
			return Err(record_shape_error(param, row, "is not a record"));
		};
		if let Some((extra, _)) = fields.iter().find(|(name, _)| !names.contains(name)) {
			return Err(record_shape_error(param, row, &format!("has unexpected field `{extra}`")));
		}
		for (name, column) in names.iter().zip(columns.iter_mut()) {
			let value = fields
				.iter()
				.find(|(field_name, _)| field_name == name)
				.ok_or_else(|| record_shape_error(param, row, &format!("is missing field `{name}`")))?
				.1
				.clone();
			column.push(value);
		}
	}

	let typed = names
		.into_iter()
		.zip(columns)
		.map(|(name, values)| {
			let (field_type, values) = typed_column(None, values, |row, expected, found| {
				record_shape_error(
					param,
					row,
					&format!("has field `{name}` of type {found}, but earlier rows typed it {expected}"),
				)
			})?;
			Ok((name, field_type, values))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	typed_rows(typed)
}

fn is_none(value: &Value) -> bool {
	matches!(value, Value::None { .. })
}

fn record_shape_error(param: &str, row: usize, detail: &str) -> ValueError {
	ValueError(Box::new(Diagnostic {
		code: "PARAM_001".to_string(),
		message: format!("parameter `{param}` row {row} {detail}"),
		label: Some("row shape mismatch".to_string()),
		help: Some("every row in a list-of-records parameter must share the same fields as row 0".to_string()),
		..Default::default()
	}))
}
