// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_model::interface::catalog::{column::Column, id::object::NamespaceId, vtable::VTable};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use super::ids::{columns::row_sequences::*, vtable::ROW_SEQUENCES};

pub fn row_sequences() -> Arc<VTable> {
	static INSTANCE: OnceLock<Arc<VTable>> = OnceLock::new();

	INSTANCE.get_or_init(|| {
		Arc::new(VTable {
			id: ROW_SEQUENCES,
			namespace: NamespaceId::SYSTEM,
			name: "row_sequences".to_string(),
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
					id: KIND,
					name: "kind".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: PERSISTED,
					name: "persisted".to_string(),
					constraint: TypeConstraint::optional_of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: NEXT,
					name: "next".to_string(),
					constraint: TypeConstraint::optional_of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: END,
					name: "end".to_string(),
					constraint: TypeConstraint::optional_of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
			],
		})
	})
	.clone()
}
