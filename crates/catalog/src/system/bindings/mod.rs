// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod grpc;
pub mod http;
pub mod list;
pub mod ws;

use reifydb_model::interface::catalog::{column::Column, id::column::ColumnId};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

pub(crate) fn common_columns() -> Vec<Column> {
	vec![
		Column {
			id: ColumnId(1),
			name: "id".to_string(),
			constraint: TypeConstraint::of(ValueType::Uint64),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		},
		Column {
			id: ColumnId(2),
			name: "namespace_id".to_string(),
			constraint: TypeConstraint::of(ValueType::Uint64),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		},
		Column {
			id: ColumnId(3),
			name: "procedure_id".to_string(),
			constraint: TypeConstraint::of(ValueType::Uint64),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		},
		Column {
			id: ColumnId(4),
			name: "name".to_string(),
			constraint: TypeConstraint::of(ValueType::Utf8),
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		},
	]
}
