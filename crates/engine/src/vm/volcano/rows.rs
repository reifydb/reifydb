// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::value::rows::{typed_column, typed_rows};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	value::Value,
};

pub(crate) fn records_rows(param: &str, records: &[Value]) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let Some(Value::Record(first_fields, _)) = records.first() else {
		return typed_rows(Vec::new());
	};
	let names: Vec<String> = first_fields.iter().map(|(name, _)| name.clone()).collect();

	let mut columns: Vec<Vec<Value>> = names.iter().map(|_| Vec::with_capacity(records.len())).collect();
	for (row, record) in records.iter().enumerate() {
		let Value::Record(fields, _) = record else {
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
			let (field_type, values) =
				typed_column(None, values, &|| Fragment::internal(&name), |row, expected, found| {
					record_shape_error(
						param,
						row,
						&format!(
							"has field `{name}` of type {found}, but earlier rows typed it {expected}"
						),
					)
				})?;
			Ok((name, field_type, values))
		})
		.collect::<Result<Vec<_>, ValueError>>()?;
	typed_rows(typed)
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
