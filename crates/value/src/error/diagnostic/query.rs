// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{error::Diagnostic, fragment::Fragment};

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
