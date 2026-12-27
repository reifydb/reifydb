// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_model::interface::catalog::{column::Column, id::object::NamespaceId, vtable::VTable};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use super::ids::{columns::columns::*, vtable::COLUMNS};

pub fn columns() -> Arc<VTable> {
	static INSTANCE: OnceLock<Arc<VTable>> = OnceLock::new();

	INSTANCE.get_or_init(|| {
		Arc::new(VTable {
			id: COLUMNS,
			namespace: NamespaceId::SYSTEM,
			name: "columns".to_string(),
			columns: vec![
				Column {
					id: ID,
					name: "id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: OBJECT_ID,
					name: "object_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: OBJECT_KIND,
					name: "object_kind".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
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
					id: TYPE,
					name: "type".to_string(),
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
					id: AUTO_INCREMENT,
					name: "auto_increment".to_string(),
					constraint: TypeConstraint::of(ValueType::Bool),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: DICTIONARY_ID,
					name: "dictionary_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
			],
		})
	})
	.clone()
}
