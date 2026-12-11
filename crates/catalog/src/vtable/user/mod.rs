// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod registry;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::metrics::sample::MetricKind;
use reifydb_value::value::{
	constraint::TypeConstraint,
	value_type::{field::FieldType, type_spec::TypeSpec},
};

#[derive(Debug, Clone)]
pub struct UserVTableColumn {
	pub name: String,

	pub type_spec: TypeSpec,

	pub kind: MetricKind,
}

impl UserVTableColumn {
	pub fn new(name: impl Into<String>, type_spec: TypeSpec, kind: MetricKind) -> Self {
		Self {
			name: name.into(),
			type_spec,
			kind,
		}
	}

	pub fn type_constraint(&self) -> TypeConstraint {
		TypeConstraint::unconstrained(self.type_spec.value_type.clone()).optional_if(self.type_spec.optional)
	}

	pub fn field_type(&self) -> FieldType {
		FieldType {
			optional: self.type_spec.optional,
			..FieldType::from(self.type_spec.value_type.clone())
		}
	}
}

pub trait UserVTable: Clone + Send + Sync + 'static {
	fn vtable(&self) -> Vec<UserVTableColumn>;

	fn get(&self) -> (RowLayout, Vec<Row>);
}
