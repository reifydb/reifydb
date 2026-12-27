// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::{
	error::number_descriptor::NumberOutOfRangeDescriptor,
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::interface::{
	catalog::{column::Column, property::ColumnPropertyKind},
	resolved::{ResolvedNamespace, object::ResolvedObject},
};
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedColumn(Arc<ResolvedColumnInner>);

#[derive(Debug, PartialEq)]
struct ResolvedColumnInner {
	pub identifier: Fragment,

	pub object: ResolvedObject,

	pub def: Column,
}

impl ResolvedColumn {
	pub fn new(identifier: Fragment, object: ResolvedObject, def: Column) -> Self {
		Self(Arc::new(ResolvedColumnInner {
			identifier,
			object,
			def,
		}))
	}

	pub fn name(&self) -> &str {
		&self.0.def.name
	}

	pub fn def(&self) -> &Column {
		&self.0.def
	}

	pub fn identifier(&self) -> &Fragment {
		&self.0.identifier
	}

	pub fn object(&self) -> &ResolvedObject {
		&self.0.object
	}

	pub fn type_constraint(&self) -> &TypeConstraint {
		&self.0.def.constraint
	}

	pub fn column_type(&self) -> ValueType {
		self.0.def.constraint.get_type()
	}

	pub fn properties(&self) -> Vec<ColumnPropertyKind> {
		self.0.def.properties.iter().map(|p| p.property.clone()).collect()
	}

	pub fn is_auto_increment(&self) -> bool {
		self.0.def.auto_increment
	}

	pub fn namespace(&self) -> Option<&ResolvedNamespace> {
		self.0.object.namespace()
	}

	pub fn qualified_name(&self) -> String {
		match self.0.object.fully_qualified_name() {
			Some(object_name) => {
				format!("{}.{}", object_name, self.name())
			}
			None => format!("{}.{}", self.0.object.identifier().text(), self.name()),
		}
	}

	pub fn fragment(&self) -> &Fragment {
		&self.0.identifier
	}

	pub fn to_static(&self) -> ResolvedColumn {
		ResolvedColumn(Arc::new(ResolvedColumnInner {
			identifier: Fragment::internal(self.0.identifier.text()),
			object: self.0.object.clone(),
			def: self.0.def.clone(),
		}))
	}
}

pub fn resolved_column_to_number_descriptor(column: &ResolvedColumn) -> NumberOutOfRangeDescriptor {
	let (namespace, table) = match column.object() {
		ResolvedObject::Table(table) => {
			(Some(table.namespace().name().to_string()), Some(table.name().to_string()))
		}
		ResolvedObject::TableVirtual(table) => {
			(Some(table.namespace().name().to_string()), Some(table.name().to_string()))
		}
		ResolvedObject::RingBuffer(rb) => {
			(Some(rb.namespace().name().to_string()), Some(rb.name().to_string()))
		}
		ResolvedObject::View(view) => {
			(Some(view.namespace().name().to_string()), Some(view.name().to_string()))
		}
		ResolvedObject::DeferredView(view) => {
			(Some(view.namespace().name().to_string()), Some(view.name().to_string()))
		}
		ResolvedObject::TransactionalView(view) => {
			(Some(view.namespace().name().to_string()), Some(view.name().to_string()))
		}
		ResolvedObject::Dictionary(dict) => {
			(Some(dict.namespace().name().to_string()), Some(dict.name().to_string()))
		}
		ResolvedObject::Series(series) => {
			(Some(series.namespace().name().to_string()), Some(series.name().to_string()))
		}
		ResolvedObject::Queue(queue) => {
			(Some(queue.namespace().name().to_string()), Some(queue.name().to_string()))
		}
	};

	NumberOutOfRangeDescriptor {
		namespace,
		table,
		column: Some(column.name().to_string()),
		column_type: Some(column.column_type()),
	}
}
