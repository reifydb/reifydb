// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use super::*;
use crate::{
	common::TimeSource,
	interface::{
		catalog::{
			column::{Column, ColumnIndex},
			id::{
				column::ColumnId,
				object::{NamespaceId, TableId},
			},
			table::Table,
		},
		resolved::{column::ResolvedColumn, object::ResolvedObject, table::ResolvedTable},
	},
};

fn test_namespace_def() -> Namespace {
	Namespace::Local {
		id: NamespaceId::SYSTEM,
		name: "public".to_string(),
		local_name: "public".to_string(),
		parent_id: NamespaceId::ROOT,
	}
}

fn test_table() -> Table {
	Table {
		id: TableId::persistent(1),
		namespace: NamespaceId::SYSTEM,
		name: "users".to_string(),
		columns: vec![
			Column {
				id: ColumnId(1),
				name: "id".to_string(),
				constraint: TypeConstraint::of(ValueType::Int64),
				properties: vec![],
				index: ColumnIndex(0),
				auto_increment: false,
				dictionary_id: None,
			},
			Column {
				id: ColumnId(2),
				name: "name".to_string(),
				constraint: TypeConstraint::of(ValueType::Utf8),
				properties: vec![],
				index: ColumnIndex(1),
				auto_increment: false,
				dictionary_id: None,
			},
		],
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: vec![],
		time: TimeSource::Processing,
	}
}

#[test]
fn test_resolved_namespace() {
	let identifier = Fragment::testing("public");
	let def = test_namespace_def();
	let resolved = ResolvedNamespace::new(identifier, def);

	assert_eq!(resolved.name(), "public");
	assert_eq!(resolved.fragment().text(), "public");
}

#[test]
fn test_resolved_table() {
	let namespace_ident = Fragment::testing("public");
	let namespace = ResolvedNamespace::new(namespace_ident, test_namespace_def());

	let table_ident = Fragment::testing("users");
	let table = ResolvedTable::new(table_ident, namespace.clone(), test_table());

	assert_eq!(table.name(), "users");
	assert_eq!(table.fully_qualified_name(), "public::users");
	assert_eq!(table.columns().len(), 2);
	assert!(table.find_column("id").is_some());
	assert!(table.find_column("nonexistent").is_none());
}

#[test]
fn test_resolved_object_enum() {
	let namespace = ResolvedNamespace::new(Fragment::testing("public"), test_namespace_def());

	let table = ResolvedTable::new(Fragment::testing("users"), namespace, test_table());

	let object = ResolvedObject::Table(table);

	assert!(object.supports_indexes());
	assert!(object.supports_mutations());
	assert_eq!(object.kind_name(), "table");
	assert_eq!(object.fully_qualified_name(), Some("public::users".to_string()));
	assert!(object.as_table().is_some());
	assert!(object.as_view().is_none());
}

#[test]
fn test_resolved_column() {
	let namespace = ResolvedNamespace::new(Fragment::testing("public"), test_namespace_def());

	let table = ResolvedTable::new(Fragment::testing("users"), namespace, test_table());

	let object = ResolvedObject::Table(table);

	let column_ident = Fragment::testing("id");

	let column = Column {
		id: ColumnId(1),
		name: "id".to_string(),
		constraint: TypeConstraint::of(ValueType::Int64),
		properties: vec![],
		index: ColumnIndex(0),
		auto_increment: false,
		dictionary_id: None,
	};

	let column = ResolvedColumn::new(column_ident, object, column);

	assert_eq!(column.name(), "id");
	assert_eq!(column.type_constraint(), &TypeConstraint::of(ValueType::Int64));
	assert!(!column.is_auto_increment());
	assert_eq!(column.qualified_name(), "public::users.id");
}
