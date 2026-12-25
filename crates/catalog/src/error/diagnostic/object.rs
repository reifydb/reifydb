// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment};

use crate::error::kind::CatalogObjectKind;

pub(crate) fn relationship_junction_mismatch(
	fragment: Fragment,
	cardinality: String,
	has_junction: bool,
) -> Diagnostic {
	Diagnostic {
		code: "CA_022".to_string(),
		rql: None,
		message: if has_junction {
			format!(
				"relationship cardinality `{}` is inconsistent with the THROUGH clause: junction provided but cardinality is not N:M",
				cardinality
			)
		} else {
			format!(
				"relationship cardinality `{}` is inconsistent with the THROUGH clause: cardinality N:M requires a THROUGH junction",
				cardinality
			)
		},
		fragment,
		label: Some("invalid relationship cardinality/junction combination".to_string()),
		help: Some("use cardinality N:M only with a THROUGH clause, and use THROUGH only with cardinality N:M"
			.to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn in_use(
	kind: CatalogObjectKind,
	namespace: String,
	name: Option<String>,
	dependents: String,
	fragment: Fragment,
) -> Diagnostic {
	let (code, label, help) = match kind {
		CatalogObjectKind::Dictionary => (
			"CA_032",
			"dictionary is in use",
			"drop or alter the dependent columns first, or use CASCADE to automatically drop all dependents",
		),
		CatalogObjectKind::Enum => (
			"CA_033",
			"enum is in use",
			"drop or alter the dependent columns first, or use CASCADE to automatically drop all dependents",
		),
		CatalogObjectKind::Event => (
			"CA_033",
			"event is in use",
			"drop or alter the dependent handlers first, or use CASCADE to automatically drop all dependents",
		),
		CatalogObjectKind::Namespace => (
			"CA_034",
			"namespace contains referenced objects",
			"drop or alter the dependent columns in other namespaces first",
		),
		CatalogObjectKind::Table => (
			"CA_035",
			"table is in use",
			"drop or alter the dependent flows first, or use CASCADE to automatically drop all dependents",
		),
		CatalogObjectKind::View => (
			"CA_036",
			"view is in use",
			"drop or alter the dependent flows first, or use CASCADE to automatically drop all dependents",
		),
		CatalogObjectKind::Flow => (
			"CA_037",
			"flow is in use",
			"drop or alter the dependent flows first, or use CASCADE to automatically drop all dependents",
		),
		CatalogObjectKind::RingBuffer => (
			"CA_038",
			"ring buffer is in use",
			"drop or alter the dependent flows first, or use CASCADE to automatically drop all dependents",
		),
		CatalogObjectKind::Queue => (
			"CA_097",
			"queue is in use",
			"drop or alter the dependents first, or use CASCADE to automatically drop all dependents",
		),
		_ => (
			"CA_032",
			"object is in use",
			"drop or alter the dependents first, or use CASCADE to automatically drop all dependents",
		),
	};
	let message = if matches!(kind, CatalogObjectKind::Namespace) {
		format!(
			"cannot drop namespace '{}' because it contains objects referenced from other namespaces: {}",
			namespace, dependents
		)
	} else {
		format!(
			"cannot drop {} '{}::{}' because it is referenced by: {}",
			kind,
			namespace,
			name.as_deref().unwrap_or(""),
			dependents
		)
	};
	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		fragment,
		label: Some(label.to_string()),
		help: Some(help.to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn invalid_relationship(reason: String, fragment: Fragment) -> Diagnostic {
	Diagnostic {
			code: "CA_115".to_string(),
			rql: None,
			message: format!("invalid relationship: {}", reason),
			fragment,
			label: Some("invalid relationship".to_string()),
			help: Some(
				"N:M cardinality requires THROUGH <table>(src_col, tgt_col); other cardinalities must omit THROUGH"
					.to_string(),
			),
			column: None,
			notes: vec![],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn invalid_definition(
	kind: CatalogObjectKind,
	name: String,
	field: &'static str,
	reason: String,
	fragment: Fragment,
) -> Diagnostic {
	Diagnostic {
		code: "CA_132".to_string(),
		rql: None,
		message: format!("invalid {} `{}`: {} {}", kind, name, field, reason),
		fragment,
		label: Some(format!("invalid {}", field)),
		help: Some(format!("fix the {} value of the definition", field)),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
