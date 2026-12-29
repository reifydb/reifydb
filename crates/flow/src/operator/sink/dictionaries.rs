// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::interface::catalog::column::Column;
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::error::FlowSinkError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OmittedDictionary {
	pub operator: String,
	pub column: String,
	pub parameter: String,
}

pub fn check_dictionary_columns(
	view: &str,
	columns: &[Column],
	input: Option<&RowLayout>,
	omitted: &[OmittedDictionary],
) -> Result<(), ValueError> {
	let Some(input) = input else {
		return Ok(());
	};
	for column in columns {
		let Some(index) = input.position(&column.name) else {
			continue;
		};
		let given = &input.columns()[index].field_type;
		if given.dictionary_id.is_some() || !matches!(given.value_type, ValueType::DictionaryId(_)) {
			continue;
		}
		return Err(FlowSinkError::UnknownDictionary {
			view: view.to_string(),
			column: column.name.clone(),
			omitted: omitted.iter().find(|omitted| omitted.column == column.name).cloned(),
		}
		.into());
	}
	Ok(())
}
