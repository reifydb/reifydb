// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

pub(crate) fn windowed_view_group_duplicate_duration(duration: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_014".to_string(),
		rql: None,
		message: format!(
			"Windowed view group members must have distinct durations; {} is given more than once",
			duration
		),
		column: None,
		fragment,
		label: Some("duration given twice".to_string()),
		help: Some("Give every member its own duration".to_string()),
		notes: vec![
				"Each member is one window duration; two members with one duration would compute the same window twice".to_string(),
			],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn windowed_view_group_requires_one_window(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_015".to_string(),
		rql: None,
		message: "Windowed view group needs exactly one window (a windowed apply or a window operator)"
			.to_string(),
		column: None,
		fragment,
		label: Some("no single window".to_string()),
		help: Some("Write exactly one windowed apply or window operator in the AS block".to_string()),
		notes: vec!["The member durations are applied to that one window".to_string()],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn windowed_view_group_window_has_duration(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_016".to_string(),
		rql: None,
		message: "Windowed view group window must not set duration; each member sets its own".to_string(),
		column: None,
		fragment,
		label: Some("duration on the window".to_string()),
		help: Some("Remove duration from the window and set it on each member".to_string()),
		notes: vec!["Example: members: [ { view: ns::v1m, duration: 1m } ]".to_string()],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn windowed_view_group_no_members(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_017".to_string(),
		rql: None,
		message: "Windowed view group needs at least one member".to_string(),
		column: None,
		fragment,
		label: Some("no members".to_string()),
		help: Some("List at least one member in WITH { members: [ ... ] }".to_string()),
		notes: vec!["Each member names its view and its duration".to_string()],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn windowed_view_group_window_has_immutable(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_018".to_string(),
		rql: None,
		message: "Windowed view group window must not set immutable; set it on the members that need it"
			.to_string(),
		column: None,
		fragment,
		label: Some("immutable on the window".to_string()),
		help: Some("Remove immutable from the window and set it on each member that needs it".to_string()),
		notes: vec!["A member without immutable keeps every row for the life of its window".to_string()],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn windowed_view_group_window_has_pane(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_020".to_string(),
		rql: None,
		message: "Windowed view group window must not set pane; set it on each rolling member".to_string(),
		column: None,
		fragment,
		label: Some("pane on the window".to_string()),
		help: Some("Remove pane from the window and set it on each member".to_string()),
		notes: vec!["Example: members: [ { view: ns::v1h, duration: 1h, pane: 1m } ]".to_string()],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn windowed_view_group_window_not_on_main_chain(fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "WINDOW_019".to_string(),
			rql: None,
			message: "Windowed view group window must be on the main chain of the AS block, not inside a join, lookup or subquery".to_string(),
			column: None,
			fragment,
			label: Some("window off the main chain".to_string()),
			help: Some("Move the window to the top level of the AS block".to_string()),
			notes: vec![
				"The member durations are applied to the top-level window only".to_string(),
			],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn windowed_view_group_members_differ(member: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_021".to_string(),
		rql: None,
		message: format!(
			"Windowed view group member {} differs from the first member in more than its window",
			member
		),
		column: None,
		fragment,
		label: Some("members differ in the shared part".to_string()),
		help: Some("Give every member the same steps up to and including the window".to_string()),
		notes: vec![
			"Members share one window operator; only the window duration, the pane, immutable and the steps after the window may differ".to_string(),
		],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn windowed_view_group_window_has_slots(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_022".to_string(),
		rql: None,
		message: "Windowed view group window must not set slots; each member sets a duration".to_string(),
		column: None,
		fragment,
		label: Some("slots on the window".to_string()),
		help: Some(
			"Remove slots from the window, or create a separate view for the window over slots".to_string()
		),
		notes: vec!["Members are sized by time only".to_string()],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn windowed_view_group_window_kind_unsupported(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "WINDOW_023".to_string(),
		rql: None,
		message: "Windowed view group window must be tumbling or rolling".to_string(),
		column: None,
		fragment,
		label: Some("window kind not supported".to_string()),
		help: Some("Use a tumbling or rolling window, or create a separate view for each window".to_string()),
		notes: vec!["Sliding and session windows cannot be shared by the members of a group".to_string()],
		cause: None,
		operator_chain: None,
	}
}
