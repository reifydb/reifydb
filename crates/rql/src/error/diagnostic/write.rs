// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

pub(crate) fn changes_with_refused(reason: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "OP_004".to_string(),
			rql: None,
			message: format!("changes cannot run with this WITH block: {}", reason),
			column: None,
			fragment,
			label: Some("refused WITH block".to_string()),
			help: Some(
				"Each of insert, update and delete says what that change becomes: insert: insert|drop, update: update|insert|drop, delete: delete|insert|drop"
					.to_string(),
			),
			notes: vec![],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn insert_with_only_for_queues(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "INSERT_005".to_string(),
		rql: None,
		message: "INSERT ... WITH is only supported for queues".to_string(),
		column: None,
		fragment,
		label: Some("WITH on a non-queue target".to_string()),
		help: Some("Remove the WITH block, or target a queue created with CREATE QUEUE".to_string()),
		notes: vec!["deduplication_key and not_before only have meaning for queue items".to_string()],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn insert_with_key_on_deduplicating_queue(fragment: Fragment, queue: String, by: String) -> Diagnostic {
	Diagnostic {
		code: "INSERT_008".to_string(),
		rql: None,
		message: format!(
			"queue `{}` declares deduplicate by {{{}}}; INSERT WITH deduplication_key is not allowed",
			queue, by
		),
		column: None,
		fragment,
		label: Some("deduplication_key on a deduplicating queue".to_string()),
		help: Some(
			"remove the deduplication_key option, or drop the queue's deduplicate declaration".to_string()
		),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn queue_immutable(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "QUEUE_001".to_string(),
		rql: None,
		message: "queue items are immutable".to_string(),
		column: None,
		fragment,
		label: Some("UPDATE and DELETE are not supported on a queue".to_string()),
		help: Some("Items leave a queue by being acknowledged or by retention, not by being edited".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn view_not_writable(
	namespace: String,
	view: String,
	operation: &'static str,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "VIEW_001".to_string(),
		rql: None,
		message: format!("view `{namespace}::{view}` is written only by its flow: {operation} is not allowed"),
		column: None,
		fragment,
		label: Some("a view is written only by its flow".to_string()),
		help: Some("write to the source the view reads instead".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn insert_mixed_row_types(fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "INSERT_003".to_string(),
			rql: None,
			message: "Cannot mix keyed {key: value} and ordinal (value, ...) rows in the same INSERT"
				.to_string(),
			column: None,
			fragment,
			label: Some("mixed row types".to_string()),
			help: Some("Use either all keyed rows [{id: 1, name: \"Alice\"}] or all ordinal rows [(1, \"Alice\")] in a single INSERT".to_string()),
			notes: vec![
				"Keyed rows use curly braces: { column: value, ... }".to_string(),
				"Ordinal rows use parentheses: (value1, value2, ...)".to_string(),
				"All rows in a single INSERT must use the same style".to_string(),
			],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn insert_ordinal_wrong_length(
	fragment: Fragment,
	expected: usize,
	actual: usize,
	column_names: Vec<String>,
) -> Diagnostic {
	Diagnostic {
		code: "INSERT_004".to_string(),
		rql: None,
		message: format!("Ordinal INSERT expects {} values (one per column), got {}", expected, actual),
		column: None,
		fragment,
		label: Some(format!("expected {} values", expected)),
		help: Some(format!("Provide a value for each column in order: ({})", column_names.join(", "))),
		notes: vec![
			format!("Table has {} columns: {}", expected, column_names.join(", ")),
			"Ordinal inserts must provide a value for every column".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}
