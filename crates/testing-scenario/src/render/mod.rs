// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::Value;

pub fn literal(value: &Value) -> String {
	match value {
		Value::None {
			..
		} => "none".to_string(),
		Value::Utf8(text) => quote(text),
		Value::Bool(_)
		| Value::Float32(_)
		| Value::Float64(_)
		| Value::Int1(_)
		| Value::Int16(_)
		| Value::Int32(_)
		| Value::Int64(_)
		| Value::Int128(_)
		| Value::Uint1(_)
		| Value::Uint16(_)
		| Value::Uint32(_)
		| Value::Uint64(_)
		| Value::Uint128(_)
		| Value::Decimal(_) => value.to_string(),
		other => panic!("scenario rows cannot render a {:?} literal", other.get_type()),
	}
}

fn quote(text: &str) -> String {
	let mut out = String::with_capacity(text.len() + 2);
	out.push('"');
	for character in text.chars() {
		match character {
			'"' => out.push_str("\\\""),
			'\\' => out.push_str("\\\\"),
			'\n' => out.push_str("\\n"),
			'\r' => out.push_str("\\r"),
			'\t' => out.push_str("\\t"),
			_ => out.push(character),
		}
	}
	out.push('"');
	out
}

pub fn row(columns: &[&'static str], values: &[Value]) -> String {
	assert_eq!(
		columns.len(),
		values.len(),
		"row generator produced {} values for {} columns",
		values.len(),
		columns.len()
	);

	let fields: Vec<String> =
		columns.iter().zip(values).map(|(column, value)| format!("{}: {}", column, literal(value))).collect();

	format!("{{ {} }}", fields.join(", "))
}

pub fn insert_statements(
	table: &str,
	columns: &[&'static str],
	rows: impl Iterator<Item = Vec<Value>>,
	batch_size: usize,
) -> Vec<String> {
	assert!(batch_size > 0, "insert batch size must be positive");

	let mut statements = Vec::new();
	let mut batch: Vec<String> = Vec::with_capacity(batch_size);

	for values in rows {
		batch.push(row(columns, &values));
		if batch.len() == batch_size {
			statements.push(format!("INSERT {} [{}]", table, batch.join(", ")));
			batch.clear();
		}
	}

	if !batch.is_empty() {
		statements.push(format!("INSERT {} [{}]", table, batch.join(", ")));
	}

	statements
}

#[cfg(test)]
mod tests;
