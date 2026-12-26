// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

use crate::error::kind::{CatalogObjectKind, NameKind};

pub(crate) fn already_exists(
	kind: CatalogObjectKind,
	namespace: String,
	name: String,
	fragment: Fragment,
) -> Diagnostic {
	let (code, kind_str, help) = match kind {
		CatalogObjectKind::Namespace => {
			("CA_001", "namespace", "choose a different name or drop the existing namespace first")
		}
		CatalogObjectKind::Table => (
			"CA_003",
			"table",
			"choose a different name, drop the existing table or create table in a different namespace",
		),
		CatalogObjectKind::View => (
			"CA_003",
			"view",
			"choose a different name, drop the existing view or create view in a different namespace",
		),
		CatalogObjectKind::Flow => (
			"CA_030",
			"flow",
			"choose a different name, drop the existing flow or create flow in a different namespace",
		),
		CatalogObjectKind::RingBuffer => (
			"CA_005",
			"ring buffer",
			"choose a different name, drop the existing ring buffer or create ring buffer in a different namespace",
		),
		CatalogObjectKind::Queue => (
			"CA_116",
			"queue",
			"choose a different name, drop the existing queue or create queue in a different namespace",
		),
		CatalogObjectKind::Dictionary => (
			"CA_108",
			"dictionary",
			"choose a different name, drop the existing dictionary or create dictionary in a different namespace",
		),
		CatalogObjectKind::Enum => {
			("CA_003", "enum", "choose a different name or drop the existing enum first")
		}
		CatalogObjectKind::Event => {
			("CA_003", "event", "choose a different name or drop the existing event first")
		}
		CatalogObjectKind::VirtualTable => (
			"CA_111",
			"virtual table",
			"choose a different name or unregister the existing virtual table first",
		),
		CatalogObjectKind::Handler => {
			("CA_003", "handler", "choose a different name or drop the existing handler first")
		}
		CatalogObjectKind::Series => {
			("CA_003", "series", "choose a different name or drop the existing series first")
		}
		CatalogObjectKind::Identity => {
			("CA_040", "identity", "choose a different name or drop the existing identity first")
		}
		CatalogObjectKind::IdentityAttribute => (
			"CA_090",
			"user attribute",
			"choose a different name or drop the existing user attribute first",
		),
		CatalogObjectKind::Role => {
			("CA_041", "role", "choose a different name or drop the existing role first")
		}
		CatalogObjectKind::Policy => {
			("CA_042", "policy", "choose a different name or drop the existing policy first")
		}
		CatalogObjectKind::Migration => ("CA_046", "migration", "choose a different name for the migration"),
		CatalogObjectKind::Column => ("CA_003", "column", "ensure the column exists in the definition"),
		CatalogObjectKind::Source => (
			"CA_060",
			"source",
			"choose a different name, drop the existing source or create source in a different namespace",
		),
		CatalogObjectKind::Sink => (
			"CA_061",
			"sink",
			"choose a different name, drop the existing sink or create sink in a different namespace",
		),
		CatalogObjectKind::Procedure => (
			"CA_080",
			"procedure",
			"choose a different name, drop the existing procedure or create procedure in a different namespace",
		),
		CatalogObjectKind::TestProcedure => (
			"CA_081",
			"test procedure",
			"choose a different name or drop the existing test procedure first",
		),
		CatalogObjectKind::Binding => {
			("CA_087", "binding", "choose a different protocol key or drop the existing binding first")
		}
		CatalogObjectKind::Relationship => {
			("CA_112", "relationship", "choose a different name or drop the existing relationship first")
		}
		CatalogObjectKind::AuthenticationMethod => (
			"CA_117",
			"authentication method",
			"use ALTER AUTHENTICATION METHOD to change it, or drop it first",
		),
		CatalogObjectKind::WindowedViewGroup => (
			"CA_134",
			"windowed view group",
			"choose a different name, drop the existing windowed view group or create it in a different namespace",
		),
		CatalogObjectKind::DurableSubscription => (
			"CA_141",
			"durable subscription",
			"choose a different name, drop the existing durable subscription or create it in a different namespace",
		),
		CatalogObjectKind::Token => ("CA_140", "token", "tokens are unique; this should never happen"),
		CatalogObjectKind::Credential => ("CA_146", "credential", "drop the existing credential first"),
		CatalogObjectKind::Grant => ("CA_148", "grant", "the user already holds this role"),
	};
	let message = if matches!(
		kind,
		CatalogObjectKind::Namespace
			| CatalogObjectKind::Migration
			| CatalogObjectKind::IdentityAttribute
			| CatalogObjectKind::AuthenticationMethod
			| CatalogObjectKind::Credential
	) {
		format!("{} `{}` already exists", kind_str, name)
	} else if matches!(kind, CatalogObjectKind::Grant) {
		format!("{} `{}` to `{}` already exists", kind_str, name, namespace)
	} else {
		format!("{} `{}::{}` already exists", kind_str, namespace, name)
	};
	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		fragment,
		label: Some(format!("duplicate {} definition", kind_str)),
		help: Some(help.to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn queue_owned_by_view(
	name: String,
	operation: &'static str,
	help: &'static str,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_136".to_string(),
		rql: None,
		message: format!("queue `{name}` belongs to its queue view: {operation} is not allowed"),
		fragment,
		label: Some("owned by a queue view".to_string()),
		help: Some(help.to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn name_taken(existing: NameKind, namespace: String, name: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_137".to_string(),
		rql: None,
		message: format!("name `{namespace}::{name}` is already taken by a {existing}"),
		fragment,
		label: Some("name already in use".to_string()),
		help: Some(format!("choose a different name or drop the existing {existing}")),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn hook_kind_mismatch(hook: NameKind, path: String, actual: NameKind, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "CA_152".to_string(),
		rql: None,
		message: format!("hook for {hook} `{path}` can never run: it is a {actual}"),
		fragment,
		label: Some(format!("hooked as a {hook}")),
		help: Some(format!("register the hook for a {actual}, or use a different name")),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
