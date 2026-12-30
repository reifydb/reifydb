// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, OnceLock};

use reifydb_model::interface::catalog::{column::Column, id::object::NamespaceId, vtable::VTable};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

use crate::system::ids::{columns::procedures::rql::*, vtable::PROCEDURES_RQL};

pub fn procedures_rql() -> Arc<VTable> {
	static INSTANCE: OnceLock<Arc<VTable>> = OnceLock::new();

	INSTANCE.get_or_init(|| {
		Arc::new(VTable {
			id: PROCEDURES_RQL,
			namespace: NamespaceId::SYSTEM_PROCEDURE,
			name: "rql".to_string(),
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
					id: RETURN_TYPE,
					name: "return_type".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: BODY,
					name: "body".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: TRIGGER_KIND,
					name: "trigger_kind".to_string(),
					constraint: TypeConstraint::of(ValueType::Utf8),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: EVENT_SUMTYPE_ID,
					name: "event_sumtype_id".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint64),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: EVENT_VARIANT_INDEX,
					name: "event_variant_index".to_string(),
					constraint: TypeConstraint::of(ValueType::Uint16),
					properties: vec![],
					auto_increment: false,
					dictionary_id: None,
				},
				Column {
					id: RUN_AS,
					name: "run_as".to_string(),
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
