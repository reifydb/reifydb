// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

use crate::diagnostic::OperationKind;

pub(crate) fn operator_missing_braces(kind: OperationKind, fragment: Fragment) -> Diagnostic {
	let (code, message, help, notes) = match kind {
		OperationKind::Sort => (
			"SORT_001",
			"SORT requires curly braces around columns",
			"Wrap SORT columns in curly braces, e.g., 'SORT {name}' or 'SORT {name:ASC, age:DESC}'",
			vec![
				"SORT always requires curly braces: SORT {column}".to_string(),
				"Multiple columns: SORT {col1:ASC, col2:DESC}".to_string(),
			],
		),
		OperationKind::Map => (
			"MAP_002",
			"MAP requires curly braces around expressions",
			"Wrap MAP expressions in curly braces, e.g., 'MAP {name}' or 'MAP {name, age}'",
			vec![
				"MAP always requires curly braces: MAP {expression}".to_string(),
				"Multiple expressions: MAP {expr1, expr2}".to_string(),
			],
		),
		OperationKind::Extend => (
			"EXTEND_003",
			"EXTEND requires curly braces around expressions",
			"Wrap EXTEND expressions in curly braces, e.g., 'EXTEND {total: price * qty}'",
			vec![
				"EXTEND always requires curly braces: EXTEND {expression}".to_string(),
				"Multiple expressions: EXTEND {expr1, expr2}".to_string(),
			],
		),
		OperationKind::Patch => (
			"PATCH_001",
			"PATCH requires curly braces around expressions",
			"Wrap PATCH expressions in curly braces, e.g., 'PATCH {status: \"active\"}'",
			vec![
				"PATCH always requires curly braces: PATCH {expression}".to_string(),
				"Multiple expressions: PATCH {expr1, expr2}".to_string(),
			],
		),
		OperationKind::Apply => (
			"APPLY_002",
			"APPLY requires curly braces around arguments",
			"Wrap APPLY arguments in curly braces, e.g., 'APPLY running_sum {value}'",
			vec![
				"APPLY always requires curly braces: APPLY operator {arguments}".to_string(),
				"No arguments: APPLY counter {}".to_string(),
				"Multiple arguments: APPLY op {arg1, arg2}".to_string(),
			],
		),
		OperationKind::Aggregate => (
			"AGGREGATE_004",
			"AGGREGATE requires curly braces around aggregation expressions",
			"Wrap aggregation expressions in curly braces, e.g., 'AGGREGATE {count(id)} BY {name}'",
			vec![
				"AGGREGATE always requires curly braces: AGGREGATE {expressions} BY {columns}"
					.to_string(),
				"Example: AGGREGATE {sum(amount), avg(price)} BY {category}".to_string(),
			],
		),
		OperationKind::AggregateBy => (
			"AGGREGATE_005",
			"AGGREGATE BY requires curly braces around grouping columns",
			"Wrap BY columns in curly braces, e.g., 'AGGREGATE {count(id)} BY {name}'",
			vec![
				"AGGREGATE BY always requires curly braces: BY {columns}".to_string(),
				"Global aggregation (no grouping): BY {}".to_string(),
				"Multiple columns: BY {col1, col2}".to_string(),
			],
		),
		OperationKind::Returning => (
			"RETURNING_001",
			"RETURNING requires curly braces around expressions",
			"Wrap RETURNING expressions in curly braces, e.g., 'RETURNING {id, name}'",
			vec![
				"RETURNING always requires curly braces: RETURNING {expressions}".to_string(),
				"All columns: RETURNING {*}".to_string(),
				"Computed: RETURNING {id, total: price * qty}".to_string(),
			],
		),
	};
	Diagnostic {
		code: code.to_string(),
		rql: None,
		message: message.to_string(),
		column: None,
		fragment,
		label: Some("missing curly braces".to_string()),
		help: Some(help.to_string()),
		notes,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn operator_with_duplicate_key(key: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "OP_003".to_string(),
		rql: None,
		message: format!("WITH key `{}` is given more than once", key),
		column: None,
		fragment,
		label: Some("key given twice".to_string()),
		help: Some("Each WITH key may appear at most once in its block".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn update_missing_assignments_block(fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "UPDATE_001".to_string(),
			rql: None,
			message: "UPDATE requires an assignments block".to_string(),
			column: None,
			fragment,
			label: Some("missing assignments block".to_string()),
			help: Some(
				"Specify the fields to update in curly braces, e.g., 'UPDATE users { name: 'alice' } FILTER id == 1'"
					.to_string(),
			),
			notes: vec![
				"The assignments block specifies which columns to update and their new values".to_string(),
				"Use colon syntax for assignments: { column: value, ... }".to_string(),
				"Example: UPDATE users { name: 'alice', age: 30 } FILTER id == 1".to_string(),
			],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn update_empty_assignments_block(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "UPDATE_002".to_string(),
		rql: None,
		message: "UPDATE assignments block cannot be empty".to_string(),
		column: None,
		fragment,
		label: Some("empty assignments block".to_string()),
		help: Some(
			"Specify at least one field to update, e.g., 'UPDATE users { name: 'alice' } FILTER id == 1'"
				.to_string(),
		),
		notes: vec![
			"At least one column must be specified for update".to_string(),
			"Example: UPDATE users { name: 'alice', age: 30 } FILTER id == 1".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn update_missing_filter_clause(fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "UPDATE_003".to_string(),
			rql: None,
			message: "UPDATE requires a FILTER clause".to_string(),
			column: None,
			fragment,
			label: Some("missing FILTER clause".to_string()),
			help: Some(
				"Add a FILTER clause to specify which rows to update, e.g., 'UPDATE users { name: 'alice' } FILTER id == 1'"
					.to_string(),
			),
			notes: vec![
				"The FILTER clause is required to prevent accidental mass updates".to_string(),
				"It specifies the condition for selecting rows to update".to_string(),
				"Example: UPDATE users { name: 'alice' } FILTER id == 1".to_string(),
			],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn delete_missing_target(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "DELETE_001".to_string(),
		rql: None,
		message: "DELETE requires a target table".to_string(),
		column: None,
		fragment,
		label: Some("missing target table".to_string()),
		help: Some("Specify the table to delete from, e.g., 'DELETE users FILTER id == 1'".to_string()),
		notes: vec![
			"The target table specifies which table to delete rows from".to_string(),
			"Example: DELETE users FILTER id == 1".to_string(),
			"Example with namespace: DELETE test::users FILTER id == 1".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn delete_missing_filter_clause(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "DELETE_002".to_string(),
		rql: None,
		message: "DELETE requires a FILTER clause".to_string(),
		column: None,
		fragment,
		label: Some("missing FILTER clause".to_string()),
		help: Some("Add a FILTER clause to specify which rows to delete, e.g., 'DELETE users FILTER id == 1'"
			.to_string()),
		notes: vec![
			"The FILTER clause is required to prevent accidental mass deletes".to_string(),
			"It specifies the condition for selecting rows to delete".to_string(),
			"Example: DELETE users FILTER id == 1".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn insert_missing_target(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "INSERT_001".to_string(),
		rql: None,
		message: "INSERT requires a target table".to_string(),
		column: None,
		fragment,
		label: Some("missing target table".to_string()),
		help: Some("Specify the table to insert into, e.g., 'INSERT users [{ id: 1, name: \"Alice\" }]'"
			.to_string()),
		notes: vec![
			"The target table specifies where to insert the data".to_string(),
			"Example: INSERT users [{ id: 1, name: \"Alice\" }]".to_string(),
			"Example with namespace: INSERT test::users [{ id: 1, name: \"Alice\" }]".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn insert_missing_source(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "INSERT_002".to_string(),
		rql: None,
		message: "INSERT requires a data source".to_string(),
		column: None,
		fragment,
		label: Some("missing data source".to_string()),
		help: Some("Specify the data to insert, e.g., 'INSERT users [{ id: 1, name: \"Alice\" }]'".to_string()),
		notes: vec![
			"Use inline array directly: INSERT users [{ id: 1 }, { id: 2 }]".to_string(),
			"Use variable directly: INSERT users $data".to_string(),
			"Use FROM for table sources: INSERT target_table FROM source_table".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn insert_with_unknown_option(fragment: Fragment, option: String) -> Diagnostic {
	Diagnostic {
		code: "INSERT_006".to_string(),
		rql: None,
		message: format!("unknown INSERT WITH option `{}`", option),
		column: None,
		fragment,
		label: Some("unknown option".to_string()),
		help: Some("INSERT ... WITH accepts deduplication_key and not_before".to_string()),
		notes: vec!["Example: INSERT ns::jobs [{ id: 1 }] WITH { deduplication_key: \"job-1\" }".to_string()],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn insert_with_duplicate_option(fragment: Fragment, option: String) -> Diagnostic {
	Diagnostic {
		code: "INSERT_007".to_string(),
		rql: None,
		message: format!("duplicate INSERT WITH option `{}`", option),
		column: None,
		fragment,
		label: Some("option given twice".to_string()),
		help: Some("Each INSERT WITH option may appear at most once".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
