// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, value::value_type::ValueType};

use crate::{error::diagnostic::flow::flow_diagnostic, flow::parameter::ParameterKind};

pub fn flow_parameter_unknown(operator: &str, parameter: &str, known: &[String]) -> Diagnostic {
	let help = match known {
		[] => format!("{operator} takes no parameters."),
		_ => format!("{operator} takes {}.", known.join(", ")),
	};
	flow_diagnostic("FLOW_108", format!("{operator} has no parameter '{parameter}'"), &help)
}

pub fn flow_parameter_wrong_kind(
	operator: &str,
	parameter: &str,
	expected: ParameterKind,
	found: &ValueType,
) -> Diagnostic {
	flow_diagnostic(
		"FLOW_109",
		format!("parameter '{parameter}' of {operator} is {found}, expected {expected}"),
		"Check the value of the parameter in the apply block.",
	)
}

pub fn flow_parameter_missing(operator: &str, parameter: &str, expected: ParameterKind) -> Diagnostic {
	flow_diagnostic(
		"FLOW_110",
		format!("{operator} needs the parameter '{parameter}', expected {expected}"),
		"Add the parameter to the apply block.",
	)
}

pub fn flow_parameter_invalid_duration(operator: &str, parameter: &str, text: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_111",
		format!("parameter '{parameter}' of {operator} is '{text}', which is not a duration"),
		"Write a duration such as 1s, 5m or 1h.",
	)
}

pub fn flow_parameter_column_not_found(
	operator: &str,
	parameter: &str,
	column: &str,
	columns: &[String],
) -> Diagnostic {
	flow_diagnostic(
		"FLOW_112",
		format!(
			"parameter '{parameter}' of {operator} names the column '{column}', which its input does not have"
		),
		&format!("The input has the columns {}.", columns.join(", ")),
	)
}
