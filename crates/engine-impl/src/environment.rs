// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_rql_evaluate::tree::row::overlay_row;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		value_type::{ValueType, field::FieldType},
	},
};

pub fn create_env_rows() -> Result<(RowLayout, Vec<Row>), ValueError> {
	let entries = [("version", Value::Utf8("0.0.1".to_string())), ("answer", Value::uint8(42))];
	let layout = RowLayout::overlay([
		("key".to_string(), FieldType::from(ValueType::Utf8)),
		("value".to_string(), FieldType::from(ValueType::Any)),
	])?;
	let rows = entries
		.into_iter()
		.map(|(key, value)| overlay_row([Value::Utf8(key.to_string()), Value::Any(Box::new(value))]))
		.collect();
	Ok((layout, rows))
}
