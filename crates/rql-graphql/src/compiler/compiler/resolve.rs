// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::{
	column::Column, id::object::NamespaceId, namespace::Namespace, partition::PartitionColumn,
	relationship::RelationshipObject, table::Table, view::View,
};
use reifydb_rql_syntax::print::quote_ident;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{
	compiler::compiler::{Compiler, CompilerError},
	document::{position::Positioned, value::Name},
};

pub(crate) enum Entry {
	Namespace(Namespace),
	Object(ReadObject),
}

pub(crate) enum ReadObject {
	Table(Table),
	View(View),
}

impl ReadObject {
	pub(crate) fn id(&self) -> RelationshipObject {
		match self {
			ReadObject::Table(table) => table.id.into(),
			ReadObject::View(view) => view.id().into(),
		}
	}

	pub(crate) fn namespace(&self) -> NamespaceId {
		match self {
			ReadObject::Table(table) => table.namespace,
			ReadObject::View(view) => view.namespace(),
		}
	}

	pub(crate) fn name(&self) -> &str {
		match self {
			ReadObject::Table(table) => table.name(),
			ReadObject::View(view) => view.name(),
		}
	}

	pub(crate) fn columns(&self) -> &[Column] {
		match self {
			ReadObject::Table(table) => &table.columns,
			ReadObject::View(view) => view.columns(),
		}
	}

	pub(crate) fn partition_by(&self) -> &[PartitionColumn] {
		match self {
			ReadObject::Table(table) => &table.partition_by,
			ReadObject::View(view) => view.partition_by(),
		}
	}
}

impl Compiler {
	pub(crate) fn resolve_top(
		&self,
		tx: &mut Transaction<'_>,
		name: &Positioned<Name>,
	) -> Result<Entry, CompilerError> {
		let object = self.find_named_object(tx, NamespaceId::DEFAULT, name)?;
		let namespace = self.catalog.find_namespace_by_name(tx, &name.node.0)?;
		match (object, namespace) {
			(Some(_), Some(_)) => Err(CompilerError::AmbiguousName {
				name: name.node.0.clone(),
				pos: name.pos,
			}),
			(object, namespace) => entry(object, namespace, name),
		}
	}

	pub(crate) fn resolve_in(
		&self,
		tx: &mut Transaction<'_>,
		namespace: &Namespace,
		name: &Positioned<Name>,
	) -> Result<Entry, CompilerError> {
		let object = self.find_named_object(tx, namespace.id(), name)?;
		let path = format!("{}::{}", namespace.name(), name.node.0);
		let child = self.catalog.find_namespace_by_name(tx, &path)?;
		entry(object, child, name)
	}

	pub(crate) fn find_object(
		&self,
		tx: &mut Transaction<'_>,
		object: RelationshipObject,
	) -> Result<ReadObject, CompilerError> {
		match object {
			RelationshipObject::Table(id) => Ok(ReadObject::Table(self.catalog.get_table(tx, id)?)),
			RelationshipObject::View(id) => Ok(ReadObject::View(self.catalog.get_view(tx, id)?)),
		}
	}

	pub(crate) fn qualified_name(
		&self,
		tx: &mut Transaction<'_>,
		object: &ReadObject,
	) -> Result<String, CompilerError> {
		let namespace = self.catalog.get_namespace(tx, object.namespace())?;
		let mut segments = namespace.name().split("::").map(quoted).collect::<Result<Vec<_>, _>>()?;
		segments.push(quoted(object.name())?);
		Ok(segments.join("::"))
	}

	fn find_named_object(
		&self,
		tx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &Positioned<Name>,
	) -> Result<Option<ReadObject>, CompilerError> {
		if let Some(table) = self.catalog.find_table_by_name(tx, namespace, &name.node.0)? {
			return Ok(Some(ReadObject::Table(table)));
		}
		Ok(self.catalog.find_view_by_name(tx, namespace, &name.node.0)?.map(ReadObject::View))
	}
}

fn entry(
	object: Option<ReadObject>,
	namespace: Option<Namespace>,
	name: &Positioned<Name>,
) -> Result<Entry, CompilerError> {
	match (object, namespace) {
		(Some(object), _) => Ok(Entry::Object(object)),
		(None, Some(namespace)) if namespace.is_remote() => Err(CompilerError::RemoteNamespace {
			name: name.node.0.clone(),
			pos: name.pos,
		}),
		(None, Some(namespace)) => Ok(Entry::Namespace(namespace)),
		(None, None) => Err(CompilerError::UnknownField {
			field: name.node.0.clone(),
			pos: name.pos,
		}),
	}
}

pub(crate) fn quoted(name: &str) -> Result<String, CompilerError> {
	Ok(quote_ident(name).map_err(ValueError::from)?.into_owned())
}
