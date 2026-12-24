// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_model::interface::catalog::{
	column::{Column, ColumnIndex},
	id::object::NamespaceId,
	vtable::VTable,
};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use crate::system::ids::{columns::subscriptions::ephemeral::*, vtable::SUBSCRIPTIONS_EPHEMERAL};

pub fn subscriptions_ephemeral() -> Arc<VTable> {
	static INSTANCE: OnceLock<Arc<VTable>> = OnceLock::new();

	INSTANCE.get_or_init(|| {
		Arc::new(VTable {
			id: SUBSCRIPTIONS_EPHEMERAL,
			namespace: NamespaceId::SYSTEM_SUBSCRIPTION,
			name: "ephemeral".to_string(),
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
					id: CAPACITY,
					name: "capacity".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					index: ColumnIndex(1),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: PENDING,
					name: "pending".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					index: ColumnIndex(2),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: OVERRUN,
					name: "overrun".to_string(),
					constraint: TypeConstraint::optional_of(ValueType::Uint16),
					properties: vec![],
					index: ColumnIndex(3),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: HYDRATING,
					name: "hydrating".to_string(),
					constraint: TypeConstraint::of(ValueType::Bool),
					properties: vec![],
					index: ColumnIndex(4),
					auto_increment: false,
					dictionary_id: None,
				},
			],
		})
	})
	.clone()
}
