// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_value::{
	error::ValueError,
	fragment::LazyFragment,
	value::{
		Value,
		decimal::widen::{integer_digits, widened_decimal},
		dictionary::DictionaryEntryId,
		value_type::{ValueType, field::FieldType, type_spec::TypeSpec},
	},
};
use smallvec::SmallVec;

use crate::{
	interface::catalog::dictionary::Dictionary,
	internal_error,
	value::cast::{cast_none, cast_value},
};

pub fn resolved_values(
	dictionary: &Dictionary,
	distinct: &[DictionaryEntryId],
	picks: Vec<Option<usize>>,
	found: Vec<Option<Value>>,
) -> Result<Vec<Value>, ValueError> {
	if found.len() != distinct.len() {
		return Err(internal_error!(
			"a dictionary get answered {} values for {} ids",
			found.len(),
			distinct.len()
		));
	}
	picks.into_iter()
		.map(|pick| match pick {
			None => Ok(Value::none_of(dictionary.value_type.clone())),
			Some(index) => match (found[index].clone(), distinct[index].to_u128()) {
				(Some(value), _) => Ok(value),
				(None, id) => Err(internal_error!(
					"dictionary {} ({:?}) has no entry for id {}",
					dictionary.name,
					dictionary.id,
					id
				)),
			},
		})
		.collect()
}

pub fn typed_rows(columns: Vec<(String, FieldType, Vec<Value>)>) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let row_count = columns.first().map_or(0, |(_, _, values)| values.len());
	let mut rows: Vec<Vec<Value>> = (0..row_count).map(|_| Vec::with_capacity(columns.len())).collect();
	let mut fields = Vec::with_capacity(columns.len());
	for (name, field_type, values) in columns {
		for (row, value) in rows.iter_mut().zip(values) {
			row.push(value);
		}
		fields.push((name, field_type));
	}
	Ok((
		RowLayout::overlay(fields)?,
		rows.into_iter().map(|values| Row::new(SmallVec::new(), values.into())).collect(),
	))
}

pub fn typed_column(
	declared: Option<TypeSpec>,
	values: Vec<Value>,
	fragment: &impl LazyFragment,
	mismatch: impl Fn(usize, &ValueType, &ValueType) -> ValueError,
) -> Result<(FieldType, Vec<Value>), ValueError> {
	let first = declared
		.or_else(|| values.iter().find(|value| !is_none(value)).map(|value| TypeSpec::bare(found_type(value))))
		.or_else(|| {
			values.iter().find_map(|value| match value {
				Value::None {
					inner,
				} if *inner != ValueType::Any => Some(TypeSpec::optional(inner.clone())),
				_ => None,
			})
		});
	let Some(TypeSpec {
		value_type: mut column,
		mut optional,
	}) = first
	else {
		return Ok((FieldType::none_only(), values.into_iter().map(|_| Value::none()).collect()));
	};
	column = match column {
		ValueType::Enum(_) => return Err(internal_error!("an inline row column can not be an enum")),
		other => other,
	};

	let mut held = 0u8;
	let mut stored = Vec::with_capacity(values.len());
	for (row, value) in values.into_iter().enumerate() {
		if let Value::None {
			inner,
		} = value
		{
			optional = true;
			stored.push(Err(inner));
			continue;
		}
		let any_value = matches!(
			value,
			Value::Any(_) | Value::List(_, _) | Value::Record(_, _) | Value::Tuple(_, _) | Value::Type(_)
		);
		let any_column = matches!(
			column,
			ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)
		);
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
		stored.push(Ok(cell));
	}

	let decimal = matches!(column, ValueType::Decimal { .. });
	let values = stored
		.into_iter()
		.map(|cell| match cell {
			Err(inner) => cast_none(inner, &column, fragment),
			Ok(value) if decimal => cast_value(value, &column),
			Ok(value) => Ok(value),
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	let field_type = FieldType {
		optional,
		..FieldType::from(column)
	};
	Ok((field_type, values))
}

fn found_type(value: &Value) -> ValueType {
	match value {
		Value::Type(_) => ValueType::Any,
		value => value.get_type(),
	}
}

fn is_none(value: &Value) -> bool {
	matches!(value, Value::None { .. })
}
