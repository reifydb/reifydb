// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment, value::value_type::ValueType};

pub(crate) fn time_populator_unknown_column(column: String, available: Vec<String>, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "TIME_003".to_string(),
		rql: None,
		message: format!("`{}` is declared as the #time populator but no such column exists", column),
		column: None,
		fragment,
		label: Some("unknown populator column".to_string()),
		help: Some(
			"`ts` must name a column declared on this object; #time is populated from it on every write"
				.to_string(),
		),
		notes: if available.is_empty() {
			vec!["the object declares no columns".to_string()]
		} else {
			vec![format!("available columns: {}", available.join(", "))]
		},
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn time_populator_not_date_time(column: String, found: ValueType, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "TIME_004".to_string(),
		rql: None,
		message: format!("`{}` is declared as the #time populator but is {}", column, found),
		column: None,
		fragment,
		label: Some("populator is not a DateTime".to_string()),
		help: Some("#time is a timestamp, so the column it is populated from must be declared DateTime"
			.to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn row_ttl_without_time_domain(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "TIME_005".to_string(),
		rql: None,
		message: "an object without a time domain must not declare a row ttl".to_string(),
		column: None,
		fragment,
		label: Some("row ttl on a time-less object".to_string()),
		help: Some("declare `time: event(<column>)` or `time: processing`, or drop the row ttl".to_string()),
		notes: vec!["an undeclared object is `time: none`, which carries no #time at all".to_string()],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn series_without_time(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "TIME_007".to_string(),
		rql: None,
		message: "a series must carry time".to_string(),
		column: None,
		fragment,
		label: Some("a series cannot be time-less".to_string()),
		help: Some("declare `time: event(<column>)` or `time: processing`, or leave `time` out for processing"
			.to_string()),
		notes: vec!["a series without time is a table; create a table instead".to_string()],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn time_populator_dictionary(column: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "TIME_006".to_string(),
			rql: None,
			message: format!("event-time column `{}` cannot use a dictionary", column),
			column: None,
			fragment,
			label: Some("populator uses a dictionary".to_string()),
			help: Some(
				"#time is read from the stored value, so its column must hold the DateTime itself, not a dictionary id"
					.to_string(),
			),
			notes: vec![],
			cause: None,
			operator_chain: None,
		}
}
