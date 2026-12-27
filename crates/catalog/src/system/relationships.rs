// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_model::interface::catalog::{column::Column, id::object::NamespaceId, vtable::VTable};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use super::ids::{columns::relationships::*, vtable::RELATIONSHIPS};

pub fn relationships() -> Arc<VTable> {
	static INSTANCE: OnceLock<Arc<VTable>> = OnceLock::new();

	INSTANCE.get_or_init(|| {
		Arc::new(VTable {
			id: RELATIONSHIPS,
			namespace: NamespaceId::SYSTEM,
			name: "relationships".to_string(),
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
					id: NAMESPACE_ID,
					name: "namespace_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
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
					id: SOURCE_TABLE_ID,
					name: "source_table_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: SOURCE_COLUMN_ID,
					name: "source_column_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: TARGET_TABLE_ID,
					name: "target_table_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: TARGET_COLUMN_ID,
					name: "target_column_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: JUNCTION_TABLE_ID,
					name: "junction_table_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: JUNCTION_SOURCE_COLUMN_ID,
					name: "junction_source_column_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: JUNCTION_TARGET_COLUMN_ID,
					name: "junction_target_column_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: CARDINALITY,
					name: "cardinality".to_string(),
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
