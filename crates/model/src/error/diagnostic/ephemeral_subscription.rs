// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment, value::duration::Duration};

pub fn single_statement_required(message: &str) -> Diagnostic {
	Diagnostic {
		code: "ESUBS_001".to_string(),
		rql: None,
		message: message.to_string(),
		fragment: Fragment::None,
		label: Some("expected exactly one statement".to_string()),
		help: Some("send exactly one query per subscribe request".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn ephemeral_subscription_operation_unsupported(operation: &str) -> Diagnostic {
	Diagnostic {
		code: "ESUBS_004".to_string(),
		rql: None,
		message: format!("operator `{}` is not supported in an ephemeral subscription", operation),
		fragment: Fragment::None,
		label: Some("unsupported operator in ephemeral subscription".to_string()),
		help: Some("ephemeral subscriptions support only filter, gate, map, extend, take, and distinct over a source"
			.to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn ephemeral_subscription_lagged(id: u64, capacity: usize, overrun: u16) -> Diagnostic {
	Diagnostic {
		code: "ESUBS_005".to_string(),
		rql: None,
		message: format!(
			"ephemeral subscription {} overran its {} commit capacity by {} commits and was closed",
			id, capacity, overrun
		),
		fragment: Fragment::None,
		label: Some("the subscriber did not consume changes fast enough".to_string()),
		help: Some(format!(
			"resubscribe with hydrate to receive existing rows again; the change stream cannot be resumed because the missed commits are gone, and a subscriber that overran by {} needs either a faster consumer or a capacity above {}",
			overrun, capacity
		)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn rows_option_zero(option: &str) -> Diagnostic {
	Diagnostic {
		code: "ESUBS_007".to_string(),
		rql: None,
		message: format!("expected a positive number of rows for '{}', found `0`", option),
		fragment: Fragment::None,
		label: Some("expected at least one row".to_string()),
		help: Some(format!("set {} to 1 or more, or leave it out", option)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn negative_throttle(throttle: Duration) -> Diagnostic {
	Diagnostic {
		code: "ESUBS_008".to_string(),
		rql: None,
		message: format!("expected a non-negative duration for 'throttle', found `{}`", throttle),
		fragment: Fragment::None,
		label: Some("expected a non-negative duration".to_string()),
		help: Some("set throttle to zero or a positive duration".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn negative_linger(linger: Duration) -> Diagnostic {
	Diagnostic {
		code: "ESUBS_009".to_string(),
		rql: None,
		message: format!("expected a non-negative duration for 'linger', found `{}`", linger),
		fragment: Fragment::None,
		label: Some("expected a non-negative duration".to_string()),
		help: Some("set linger to zero or a positive duration".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn single_query_required() -> Diagnostic {
	Diagnostic {
		code: "ESUBS_010".to_string(),
		rql: None,
		message: "an ephemeral subscription must be a single query".to_string(),
		fragment: Fragment::None,
		label: Some("expected a query expression here".to_string()),
		help: Some("subscribe to one query expression (FROM, MAP, FILTER, ...); DDL, DML and statements such as LET are not allowed"
			.to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn ephemeral_subscription_catalog_changed() -> Diagnostic {
	Diagnostic {
		code: "ESUBS_011".to_string(),
		rql: None,
		message: "the subscription ended because the catalog or a policy changed".to_string(),
		fragment: Fragment::None,
		label: None,
		help: Some("subscribe again to continue under the new rules".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn ephemeral_subscription_access_changed() -> Diagnostic {
	Diagnostic {
		code: "ESUBS_012".to_string(),
		rql: None,
		message: "the subscription ended because the roles or attributes of its user changed".to_string(),
		fragment: Fragment::None,
		label: None,
		help: Some("subscribe again to continue with the new rights".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub fn ephemeral_subscription_reader_lagged() -> Diagnostic {
	Diagnostic {
		code: "ESUBS_013".to_string(),
		rql: None,
		message: "the subscription ended because the server fell behind and changes were lost".to_string(),
		fragment: Fragment::None,
		label: None,
		help: Some("subscribe again to start from the current rows".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
