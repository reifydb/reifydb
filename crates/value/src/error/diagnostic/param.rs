// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{error::Diagnostic, fragment::Fragment, value::value_type::ValueType};

pub(crate) fn param_missing(operator: String, key: String, expected: &'static str) -> Diagnostic {
	Diagnostic {
		code: "CONV_005".to_string(),
		rql: None,
		message: format!("{}: required param '{}' is missing, expected {}", operator, key, expected),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Add the param to the operator's apply block".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn param_type_mismatch(
	operator: String,
	key: String,
	expected: &'static str,
	found: ValueType,
) -> Diagnostic {
	Diagnostic {
		code: "CONV_006".to_string(),
		rql: None,
		message: format!("{}: param '{}' is {}, expected {}", operator, key, found, expected),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Check the param's value in the operator's apply block".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn param_out_of_range(operator: String, key: String, value: String, target: &'static str) -> Diagnostic {
	Diagnostic {
		code: "CONV_007".to_string(),
		rql: None,
		message: format!("{}: param '{}' value {} is out of range for {}", operator, key, value, target),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Check the param's value in the operator's apply block".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn param_undeclared(operator: String, key: String) -> Diagnostic {
	Diagnostic {
		code: "CONV_010".to_string(),
		rql: None,
		message: format!("{} reads the param '{}', but does not declare it", operator, key),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Add the param to the PARAMETERS of the operator".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
