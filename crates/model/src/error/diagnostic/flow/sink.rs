// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::Diagnostic;

use crate::error::diagnostic::flow::flow_diagnostic;
pub fn flow_sink_missing_system_column(column: &str, row_idx: usize) -> Diagnostic {
	flow_diagnostic(
		"FLOW_036",
		format!("row at index {} is missing the '{}' system column", row_idx, column),
		"A view sink row is missing a required system timestamp column. This indicates an encoding bug \
		 upstream of the sink.",
	)
}

pub fn flow_sink_missing_system_column_in_batch(column: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_002",
		format!("batch is missing the '{}' system column", column),
		"A view sink batch is missing a required system column. This indicates an encoding bug upstream of the sink.",
	)
}

pub fn flow_sink_dictionary_not_found(dictionary_id: String, column: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_037",
		format!("dictionary {} not found for view column '{}'", dictionary_id, column),
		"A dictionary-encoded view column references a dictionary that no longer exists in the catalog.",
	)
}

pub fn flow_sink_dictionary_entry_not_found(dictionary_id: String, column: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_088",
		format!("dictionary {} has no entry for a value removed from view column '{}'", dictionary_id, column),
		"A view sink removed a row whose dictionary-encoded value was never interned, so the stored row cannot exist.",
	)
}

pub fn flow_sink_not_a_source_family(family: &str) -> Diagnostic {
	flow_diagnostic(
		"FLOW_047",
		format!("a view sink cannot encode a row of the {} family", family),
		"Only the table, series and ring buffer families reserve the #time slot a view sink stamps. This indicates the sink was built over the wrong shape.",
	)
}

pub fn flow_sink_missing_series_key(view: &str, column: &str, row_idx: usize) -> Diagnostic {
	flow_diagnostic(
		"FLOW_050",
		format!("row at index {} of view '{}' has no series key in column '{}'", row_idx, view, column),
		"A series view row key is built from the view's own key column, so the column must be present \
		 and hold a value convertible to an unsigned integer. A none value or an unsupported type here \
		 would collapse every row of the view onto the same key.",
	)
}

pub fn flow_sink_enum_column_mismatch(view: &str, column: &str, declared: &str, given: (&str, &str)) -> Diagnostic {
	let (given_column, given_type) = given;
	flow_diagnostic(
		"FLOW_106",
		format!(
			"view {} declares column `{}` as {}, but its query gives {}",
			view, column, declared, given_type
		),
		&format!("Declare the column as `{}: {}`, or change what the query gives.", given_column, given_type),
	)
}

pub fn flow_sink_unknown_dictionary(view: &str, column: &str, omitted: Option<(&str, &str)>) -> Diagnostic {
	let help = match omitted {
		Some((operator, parameter)) => {
			format!(
				"Give the parameter `{parameter}` of `{operator}`, or leave the column out of the view."
			)
		}
		None => "An operator gives back only the number of a dictionary entry. It must name the input column \
			 the number comes from with `dictionary_of`, or the view must leave the column out."
			.to_string(),
	};
	flow_diagnostic(
		"FLOW_107",
		format!("view {} stores column `{}`, but the dictionary of its values is not known", view, column),
		&help,
	)
}
