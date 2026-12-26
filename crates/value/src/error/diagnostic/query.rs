// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{error::Diagnostic, fragment::Fragment, value::column_count::ColumnCount};

pub fn duplicate_field(fragment: Fragment, name: &str) -> Diagnostic {
	Diagnostic {
		code: "QUERY_009".to_string(),
		rql: None,
		message: format!("field '{}' is given more than once", name),
		fragment,
		label: Some("a row, constructor, MAP or UPDATE may give each field only once".to_string()),
		help: Some("remove one of the values for this field".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn too_many_columns(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "QUERY_021".to_string(),
		rql: None,
		message: format!("more than {} columns", ColumnCount::MAX.columns()),
		fragment,
		label: Some(format!("a row can hold at most {} columns", ColumnCount::MAX.columns())),
		help: Some("use fewer columns, or keep them as items of a list or a record".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
