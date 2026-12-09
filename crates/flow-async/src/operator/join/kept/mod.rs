// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{expression::Expression, row::JoinPick};
use reifydb_value::{
	error::ValueError,
	value::{
		dictionary::DictionaryId,
		value_type::ValueType,
	},
};

pub(crate) fn kept_dictionary_columns(
	left: &RowLayout,
	right: &RowLayout,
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

pub(crate) fn entry_layout(
	raw: &RowLayout,
	decoded: &RowLayout,
	kept: &HashMap<String, DictionaryId>,
) -> Result<RowLayout, ValueError> {
	RowLayout::overlay(raw.columns().iter().zip(decoded.columns()).map(|(raw, decoded)| {
		match kept.contains_key(&raw.name) {
			true => (raw.name.clone(), raw.field_type.clone()),
			false => (decoded.name.clone(), decoded.field_type.clone()),
		}
	}))
}

pub(crate) fn dictionary_columns(layout: &RowLayout) -> Result<HashMap<String, DictionaryId>, ValueError> {
	let mut columns = HashMap::new();
	for column in layout.columns() {
		let field_type = &column.field_type;
		if let (Some(value_type), Some(dictionary)) = (&field_type.value_type, field_type.dictionary_id)
			&& *value_type.inner_type() == ValueType::DictionaryId
		{
			columns.insert(column.name.clone(), dictionary);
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
