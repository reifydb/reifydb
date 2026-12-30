// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_model::interface::catalog::{column::Column, id::object::NamespaceId, vtable::VTable};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use super::ids::{columns::operator_library_parameters::*, vtable::OPERATOR_LIBRARY_PARAMETERS};

pub fn operator_library_parameters() -> Arc<VTable> {
	static INSTANCE: OnceLock<Arc<VTable>> = OnceLock::new();

	INSTANCE.get_or_init(|| {
		Arc::new(VTable {
			id: OPERATOR_LIBRARY_PARAMETERS,
			namespace: NamespaceId::SYSTEM_FLOW_OPERATOR_LIBRARY,
			name: "parameters".to_string(),
			columns: vec![
				Column {
					id: OPERATOR_NAME,
					name: "operator_name".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: ORDINAL,
					name: "ordinal".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint16),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: NAME,
					name: "name".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: KIND,
					name: "kind".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: REQUIRED,
					name: "required".to_string(),
					constraint: TypeConstraint::of(ValueType::Bool),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: DESCRIPTION,
					name: "description".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
			],
		})
	})
	.clone()
}
