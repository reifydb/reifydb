// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_model::interface::catalog::{
	column::{Column, ColumnIndex},
	id::object::NamespaceId,
	vtable::VTable,
};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use super::ids::{columns::queues::*, vtable::QUEUES};

pub fn queues() -> Arc<VTable> {
	static INSTANCE: OnceLock<Arc<VTable>> = OnceLock::new();

	INSTANCE.get_or_init(|| {
		Arc::new(VTable {
			id: QUEUES,
			namespace: NamespaceId::SYSTEM,
			name: "queues".to_string(),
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
					id: PARTITION_BY,
					name: "partition_by".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					index: ColumnIndex(3),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: ORDERED_BY,
					name: "ordered_by".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					index: ColumnIndex(4),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: DEDUPLICATE_BY,
					name: "deduplicate_by".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					index: ColumnIndex(5),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: DEDUPLICATE_TTL,
					name: "deduplicate_ttl".to_string(),
					constraint: TypeConstraint::of(ValueType::Duration),
					properties: vec![],
					index: ColumnIndex(6),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: TIME_DOMAIN,
					name: "time_domain".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					index: ColumnIndex(7),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: TIME_COLUMN,
					name: "time_column".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					index: ColumnIndex(8),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: DEPTH,
					name: "depth".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					index: ColumnIndex(9),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: IN_FLIGHT,
					name: "in_flight".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					index: ColumnIndex(10),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: BLOCKED_KEYS,
					name: "blocked_keys".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					index: ColumnIndex(11),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: DEAD,
					name: "dead".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					index: ColumnIndex(12),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: DONE,
					name: "done".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					index: ColumnIndex(13),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: OLDEST_DUE_AT,
					name: "oldest_due_at".to_string(),
					constraint: TypeConstraint::of(ValueType::DateTime),
					properties: vec![],
					index: ColumnIndex(14),
					auto_increment: false,
					dictionary_id: None,
				},
			],
		})
	})
	.clone()
}
