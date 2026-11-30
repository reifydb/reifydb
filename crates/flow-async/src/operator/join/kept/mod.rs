// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use arrow_schema::{FieldRef, Schema, SchemaRef};
use reifydb_core::{expression::Expression, row::JoinPick};
use reifydb_value::{
	error::ValueError,
	value::{
		dictionary::DictionaryId,
		value_type::{ValueType, field::from_field},
	},
};

pub(crate) fn kept_dictionary_columns(
	left: &Schema,
	right: &Schema,
	left_keys: &[Expression],
	right_keys: &[Expression],
	pick: Option<&JoinPick>,
) -> Result<(HashMap<String, DictionaryId>, HashMap<String, DictionaryId>), ValueError> {
	let mut left_kept = dictionary_columns(left)?;
	let mut right_kept = dictionary_columns(right)?;
	if let Some(pick) = pick {
		for key in &pick.keys {
			left_kept.remove(key.column.text());
			right_kept.remove(key.column.text());
		}
	}
	loop {
		let before = left_kept.len() + right_kept.len();
		for (left_key, right_key) in left_keys.iter().zip(right_keys) {
			let (left_name, right_name) = (bare(left_key), bare(right_key));
			let paired = match (left_name, right_name) {
				(Some(l), Some(r)) => {
					matches!((left_kept.get(l), right_kept.get(r)), (Some(a), Some(b)) if a == b)
				}
				_ => false,
			};
			if !paired {
				release(&mut left_kept, left_name);
				release(&mut right_kept, right_name);
			}
		}
		if left_kept.len() + right_kept.len() == before {
			return Ok((left_kept, right_kept));
		}
	}
}

pub(crate) fn entry_schema(raw: &Schema, decoded: &Schema, kept: &HashMap<String, DictionaryId>) -> SchemaRef {
	let fields: Vec<FieldRef> = raw
		.fields()
		.iter()
		.zip(decoded.fields())
		.map(|(raw, decoded)| match kept.contains_key(raw.name()) {
			true => raw.clone(),
			false => decoded.clone(),
		})
		.collect();
	Arc::new(Schema::new(fields))
}

pub(crate) fn dictionary_columns(schema: &Schema) -> Result<HashMap<String, DictionaryId>, ValueError> {
	let mut columns = HashMap::new();
	for field in schema.fields() {
		let field_type = from_field(field)?;
		if let (Some(value_type), Some(dictionary)) = (&field_type.value_type, field_type.dictionary_id)
			&& *value_type.inner_type() == ValueType::DictionaryId
		{
			columns.insert(field.name().clone(), dictionary);
		}
	}
	Ok(columns)
}

fn bare(expression: &Expression) -> Option<&str> {
	match expression {
		Expression::Column(column) => Some(column.0.name.text()),
		Expression::AccessSource(access) => Some(access.column.name.text()),
		_ => None,
	}
}

fn release(kept: &mut HashMap<String, DictionaryId>, name: Option<&str>) {
	match name {
		Some(name) => {
			kept.remove(name);
		}
		None => kept.clear(),
	}
}

#[cfg(test)]
mod tests;
