// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{byte_size::ByteSize, error::Diagnostic, fragment::Fragment, value::value_type::ValueType};

pub fn memory_limit_exceeded(used: ByteSize, limit: ByteSize) -> Diagnostic {
	Diagnostic {
		code: "QUERY_006".to_string(),
		rql: None,
		message: format!("query exceeded its memory limit of {} (needs at least {})", limit, used),
		fragment: Fragment::None,
		label: Some("this query buffers more data in memory than the per-query limit allows".to_string()),
		help: Some(
			"reduce the amount of data the query materializes (narrow the FILTER, project fewer columns, or add a LIMIT), or raise the query memory limit"
				.to_string(),
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn column_not_found(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "QUERY_001".to_string(),
		rql: None,
		message: "column not found".to_string(),
		fragment,
		label: Some("this column does not exist in the current context".to_string()),
		help: Some("check for typos or ensure the column is defined in the input".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn condition_not_boolean(fragment: Fragment, found: ValueType) -> Diagnostic {
	Diagnostic {
		code: "QUERY_018".to_string(),
		rql: None,
		message: format!("a condition must be true or false, got {}", found),
		fragment,
		label: Some("this is not true or false".to_string()),
		help: Some("compare it with a value, for example: id == 1".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn extend_duplicate_column(fragment: Fragment, column_name: &str) -> Diagnostic {
	Diagnostic {
		code: "EXTEND_002".to_string(),
		rql: None,
		message: format!("Cannot extend with duplicate column name '{}'", column_name),
		fragment,
		label: Some("column already exists in the current result set".to_string()),
		help: Some("Use a different column name or remove the existing column first".to_string()),
		column: None,
		notes: vec![
			"EXTEND operation cannot add columns that already exist in the result set".to_string(),
			"Each column name must be unique within the result set".to_string(),
			"Consider using MAP if you want to replace existing columns".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub fn unsupported_source_qualification(fragment: Fragment, name: &str) -> Diagnostic {
	Diagnostic {
		code: "QUERY_002".to_string(),
		rql: None,
		message: format!("Source qualification '{}' is not supported in RQL expressions", name),
		fragment,
		label: Some("source qualification is only allowed for join aliases in ON clauses".to_string()),
		help: Some("Remove the qualification or use it only with a join alias in the ON clause".to_string()),
		column: None,
		notes: vec![
			"RQL uses a result set-centered approach where each operation produces a new result set"
				.to_string(),
			"Source qualifications are not needed as columns are unambiguous in the result set".to_string(),
			"Only join aliases can be used for qualification within ON clauses to disambiguate columns"
				.to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub fn system_column_read_only(fragment: Fragment) -> Diagnostic {
	let name = fragment.text();
	Diagnostic {
		code: "QUERY_004".to_string(),
		rql: None,
		message: format!("system column '{}' is read-only", name),
		fragment,
		label: Some("system columns are managed automatically and cannot be set".to_string()),
		help: Some("remove this field from the INSERT/UPDATE values".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn system_column_reserved(fragment: Fragment) -> Diagnostic {
	let name = fragment.text();
	Diagnostic {
		code: "QUERY_016".to_string(),
		rql: None,
		message: format!("column name '{}' is reserved for system columns", name),
		fragment,
		label: Some("names starting with '#' always refer to system columns".to_string()),
		help: Some("rename the column so it does not start with '#'".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn stopped() -> Diagnostic {
	Diagnostic {
		code: "QUERY_022".to_string(),
		rql: None,
		message: "query stopped, nobody waits for its answer any more".to_string(),
		fragment: Fragment::None,
		label: None,
		help: Some("the request ran into its time limit, or its client went away".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn empty_aggregate(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "QUERY_014".to_string(),
		rql: None,
		message: "AGGREGATE needs at least one field".to_string(),
		fragment,
		label: Some("AGGREGATE with no fields would return rows with no columns".to_string()),
		help: Some("list a field to compute or to group by, e.g. AGGREGATE { n: math::count(x) } BY { }"
			.to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn empty_extend(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "QUERY_014".to_string(),
		rql: None,
		message: "EXTEND without an input needs at least one field".to_string(),
		fragment,
		label: Some("EXTEND with no input and no fields would return rows with no columns".to_string()),
		help: Some(
			"list a field to compute, e.g. EXTEND { x: 1 }, or give it an input, e.g. FROM t EXTEND { }"
				.to_string(),
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn empty_map(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "QUERY_014".to_string(),
		rql: None,
		message: "MAP needs at least one field".to_string(),
		fragment,
		label: Some("MAP with no fields would return rows with no columns".to_string()),
		help: Some("list the fields to keep, e.g. MAP { x }".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn as_clause_not_query(fragment: Fragment, kind: &str) -> Diagnostic {
	Diagnostic {
		code: "QUERY_005".to_string(),
		rql: None,
		message: format!("AS clause body must be a query, found {}", kind),
		fragment,
		label: Some("expected a query expression here".to_string()),
		help: Some(
			"AS { ... } accepts only query expressions (FROM, MAP, FILTER, JOIN, ...); nested DDL statements such as CREATE/DROP/ALTER are not allowed"
				.to_string(),
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn not_a_query_input(fragment: Fragment, kind: &str) -> Diagnostic {
	Diagnostic {
		code: "QUERY_010".to_string(),
		rql: None,
		message: format!("{} cannot be the input of a query step", kind),
		fragment,
		label: Some("a query was expected here".to_string()),
		help: Some(format!(
			"a step such as MAP or FILTER reads from a query; run the {} as its own statement",
			kind
		)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn changes_requires_deferred_view(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "QUERY_017".to_string(),
		rql: None,
		message: "changes runs only in deferred views, not in a batch query".to_string(),
		fragment,
		label: Some("a batch query has no changes to read".to_string()),
		help: Some(
			"define it in CREATE DEFERRED VIEW ns::name AS { ... } and read the view with FROM ns::name"
				.to_string(),
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn window_requires_deferred_view(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "QUERY_007".to_string(),
		rql: None,
		message: "window runs only in deferred views, not in a batch query".to_string(),
		fragment,
		label: Some("a batch query cannot run a window".to_string()),
		help: Some(
			"define the window in CREATE DEFERRED VIEW ns::name AS { ... } and read the view with FROM ns::name"
				.to_string(),
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn union_requires_deferred_view(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "QUERY_011".to_string(),
		rql: None,
		message: "union runs only in deferred views, not in a batch query".to_string(),
		fragment,
		label: Some("a batch query cannot run a union".to_string()),
		help: Some(
			"define the union in CREATE DEFERRED VIEW ns::name AS { ... } and read the view with FROM ns::name"
				.to_string(),
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn unknown_apply_operator(fragment: Fragment) -> Diagnostic {
	let name = fragment.text().to_string();
	Diagnostic {
		code: "QUERY_008".to_string(),
		rql: None,
		message: format!("unknown operator '{}'", name),
		fragment,
		label: Some("no operator with this name is registered".to_string()),
		help: Some("check the operator name for typos, or register the operator before applying it".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

#[cfg(test)]
mod tests;
