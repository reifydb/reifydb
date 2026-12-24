// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_model::interface::catalog::{
	column::{Column, ColumnIndex},
	id::object::NamespaceId,
	vtable::VTable,
};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use super::ids::{columns::series::*, vtable::SERIES};

pub fn series() -> Arc<VTable> {
	static INSTANCE: OnceLock<Arc<VTable>> = OnceLock::new();

	INSTANCE.get_or_init(|| {
		Arc::new(VTable {
			id: SERIES,
			namespace: NamespaceId::SYSTEM,
			name: "series".to_string(),
			columns: vec![
				Column {
					id: ID,
					name: "id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					index: ColumnIndex(0),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: NAMESPACE_ID,
					name: "namespace_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					index: ColumnIndex(1),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: NAME,
					name: "name".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					index: ColumnIndex(2),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: TAG_ID,
					name: "tag_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					index: ColumnIndex(3),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: KEY_COLUMN,
					name: "key_column".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					index: ColumnIndex(4),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: KEY_KIND,
					name: "key_kind".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					index: ColumnIndex(5),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: TIME_DOMAIN,
					name: "time_domain".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					index: ColumnIndex(6),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: TIME_COLUMN,
					name: "time_column".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					index: ColumnIndex(7),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: DURABILITY,
					name: "durability".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					index: ColumnIndex(8),
					auto_increment: false,
					dictionary_id: None,
				},
			],
		})
	})
	.clone()
}
