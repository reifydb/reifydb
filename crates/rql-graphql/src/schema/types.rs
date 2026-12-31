// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::relationship::RelationshipCardinality;
use reifydb_value::value::value_type::ValueType;

use crate::{
	compiler::compiler::plan::EnumNames,
	document::{Type, service::DirectiveLocation},
	values::InputValue,
};

#[derive(Debug, Clone, PartialEq, Default)]
pub struct TypeSystem {
	pub description: Option<String>,
	pub types: Vec<TypeEntry>,
	pub directives: Vec<DirectiveEntry>,
	pub query: Option<String>,
	pub mutation: Option<String>,
	pub subscription: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TypeEntry {
	pub name: String,
	pub description: Option<String>,
	pub kind: TypeShape,
}

impl TypeEntry {
	pub(crate) fn is_composite(&self) -> bool {
		matches!(self.kind, TypeShape::Object { .. } | TypeShape::Interface { .. } | TypeShape::Union { .. })
	}

	pub(crate) fn is_input(&self) -> bool {
		matches!(self.kind, TypeShape::Scalar(_) | TypeShape::Enum { .. } | TypeShape::InputObject { .. })
	}
}

#[derive(Debug, Clone, PartialEq)]
pub enum TypeShape {
	Scalar(Scalar),
	Object {
		implements: Vec<String>,
		fields: Vec<FieldEntry>,
	},
	Interface {
		implements: Vec<String>,
		fields: Vec<FieldEntry>,
	},
	Union {
		members: Vec<String>,
	},
	Enum {
		values: Vec<EnumEntry>,
	},
	InputObject {
		one_of: bool,
		fields: Vec<InputEntry>,
	},
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scalar {
	Int,
	Float,
	String,
	Boolean,
	Id,
	Column(ValueType),
	Custom {
		specified_by: Option<String>,
	},
}

#[derive(Debug, Clone, PartialEq)]
pub struct FieldEntry {
	pub name: String,
	pub description: Option<String>,
	pub arguments: Vec<InputEntry>,
	pub ty: Type,
	pub deprecated: Option<String>,
	pub origin: FieldOrigin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldOrigin {
	None,
	Namespace,
	Object(ObjectId),
	Column(usize),
	Link(usize),
	Changes(ObjectId),
	ChangeOp,
	ChangeId,
	ChangeRow,
	Ambiguous,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InputEntry {
	pub name: String,
	pub description: Option<String>,
	pub ty: Type,
	pub value_by_default: Option<InputValue>,
	pub deprecated: Option<String>,
	pub filter: Option<Filter>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Filter {
	pub column: usize,
	pub operator: Operator,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operator {
	Equal,
	NotEqual,
	Greater,
	GreaterOrEqual,
	Less,
	LessOrEqual,
	In,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EnumEntry {
	pub name: String,
	pub description: Option<String>,
	pub deprecated: Option<String>,
	pub origin: EnumOrigin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnumOrigin {
	None,
	SortColumn(usize),
	Tag(u8),
}

#[derive(Debug, Clone, PartialEq)]
pub struct DirectiveEntry {
	pub name: String,
	pub description: Option<String>,
	pub arguments: Vec<InputEntry>,
	pub repeatable: bool,
	pub locations: Vec<DirectiveLocation>,
	pub deprecated: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ObjectId(pub usize);

#[derive(Debug, Clone, PartialEq)]
pub struct ObjectEntry {
	pub rql: String,
	pub columns: Vec<ColumnEntry>,
	pub links: Vec<LinkEntry>,
	pub partition: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnEntry {
	pub read_as: String,
	pub filter_as: String,
	pub enum_names: Option<EnumNames>,
	pub ty: ValueType,
	pub required: bool,
}

impl ColumnEntry {
	pub(crate) fn is_series_tag(&self) -> bool {
		self.enum_names.is_some() && self.read_as == self.filter_as
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct LinkEntry {
	pub target: ObjectId,
	pub parent_column: usize,
	pub child_column: usize,
	pub cardinality: RelationshipCardinality,
	pub junction: Option<JunctionEntry>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct JunctionEntry {
	pub rql: String,
	pub parent_column: String,
	pub child_column: String,
	pub partition: Option<String>,
}
