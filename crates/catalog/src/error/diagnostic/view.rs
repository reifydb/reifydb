// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

use crate::error::NameKind;

pub(crate) fn windowed_view_group_member(view: String, group: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_132".to_string(),
		rql: None,
		message: format!("view '{}' is a member of windowed view group '{}'", view, group),
		fragment,
		label: Some("member of a windowed view group".to_string()),
		help: Some(format!("drop the group instead: drop windowed view group {}", group)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn durable_subscription_queue_view(view: String, subscription: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_143".to_string(),
		rql: None,
		message: format!("view '{}' is the queue of durable subscription '{}'", view, subscription),
		fragment,
		label: Some("queue of a durable subscription".to_string()),
		help: Some(format!("drop the subscription instead: drop durable subscription {}", subscription)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn durable_subscription_queue_namespace(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_144".to_string(),
		rql: None,
		message: "namespace 'system::subscription::queue' is reserved for durable subscription queues"
			.to_string(),
		fragment,
		label: Some("reserved namespace".to_string()),
		help: Some("objects here are created by `create durable subscription`; choose a different namespace"
			.to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn namespace_has_windowed_view_group_member(
	namespace: String,
	group: String,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_133".to_string(),
		rql: None,
		message: format!("namespace '{}' holds members of windowed view group '{}'", namespace, group),
		fragment,
		label: Some("namespace holds windowed view group members".to_string()),
		help: Some(format!("drop the group first: drop windowed view group {}", group)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn windowed_view_group_namespace_not_empty(
	group: String,
	namespace: String,
	holds: NameKind,
	name: String,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_138".to_string(),
		rql: None,
		message: format!(
			"cannot drop windowed view group `{group}`: its namespace `{namespace}` still holds {holds} `{name}`"
		),
		fragment,
		label: Some("the group's namespace is not empty".to_string()),
		help: Some(format!("drop {holds} `{namespace}::{name}` first, then drop the group")),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
