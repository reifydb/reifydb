// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::{RowLayout, names::NameLookup},
	view::Row,
};
use reifydb_model::value::rows::{typed_column, typed_rows};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
	value::Value,
};

pub(crate) fn records_rows(param: &str, records: &[Value]) -> Result<(RowLayout, Vec<Row>), ValueError> {
	let parameter = Parameter {
		name: param,
	};
	let Some(Value::Record(first_fields, _)) = records.first() else {
		return typed_rows(Vec::new());
	};
	let names: Vec<String> = first_fields.iter().map(|(name, _)| name.clone()).collect();

	let mut columns: Vec<Vec<Value>> = names.iter().map(|_| Vec::with_capacity(records.len())).collect();
	let known = NameLookup::new(names.iter().map(String::as_str));
	for (row, record) in records.iter().enumerate() {
		let Value::Record(fields, _) = record else {
			return Err(parameter.shape_error(row, "is not a record"));
		};
		if let Some((extra, _)) = fields.iter().find(|(name, _)| !known.contains(name)) {
			return Err(parameter.shape_error(row, &format!("has unexpected field `{extra}`")));
		}
		let given = NameLookup::new(fields.iter().map(|(name, _)| name.as_str()));
		for (name, column) in names.iter().zip(columns.iter_mut()) {
			let index = given
				.first(name)
				.ok_or_else(|| parameter.shape_error(row, &format!("is missing field `{name}`")))?;
			let value = fields[index].1.clone();
			column.push(value);
		}
	}

	let typed = names
		.into_iter()
		.zip(columns)
		.map(|(name, values)| {
			let (field_type, values) =
				typed_column(None, values, &|| Fragment::internal(&name), |row, expected, found| {
					parameter.shape_error(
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

struct Parameter<'a> {
	name: &'a str,
}

impl Parameter<'_> {
	fn shape_error(&self, row: usize, detail: &str) -> ValueError {
		ValueError(Box::new(Diagnostic {
			code: "PARAM_001".to_string(),
			message: format!("parameter `{}` row {row} {detail}", self.name),
			label: Some("row shape mismatch".to_string()),
			help: Some("every row in a list-of-records parameter must share the same fields as row 0"
				.to_string()),
			..Default::default()
		}))
	}
}
