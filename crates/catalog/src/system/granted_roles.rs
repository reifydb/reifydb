// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_core::interface::catalog::{
	column::{Column, ColumnIndex},
	id::object::NamespaceId,
	vtable::VTable,
};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use super::ids::{columns::granted_roles::*, vtable::GRANTED_ROLES};

pub fn granted_roles() -> Arc<VTable> {
	static INSTANCE: OnceLock<Arc<VTable>> = OnceLock::new();

	INSTANCE.get_or_init(|| {
		Arc::new(VTable {
			id: GRANTED_ROLES,
			namespace: NamespaceId::SYSTEM_IDENTITY,
			name: "roles".to_string(),
			columns: vec![
				Column {
					id: IDENTITY_ID,
					name: "identity_id".to_string(),
					constraint: TypeConstraint::unconstrained(ValueType::IdentityId),
					properties: vec![],
					index: ColumnIndex(0),
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: ROLE_ID,
					name: "role_id".to_string(),
					constraint: TypeConstraint::unconstrained(ValueType::Uint64),
					properties: vec![],
					index: ColumnIndex(1),
					auto_increment: false,
					dictionary_id: None,
				},
			],
		})
	})
	.clone()
}
