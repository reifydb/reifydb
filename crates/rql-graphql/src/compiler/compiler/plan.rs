// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::relationship::RelationshipCardinality;
use reifydb_value::value::Value;

pub const KEYS_PARAM: &str = "k";

#[derive(Debug, Clone, PartialEq)]
pub struct ReadPlan {
	pub fields: Vec<PlanField>,
	pub reads: Vec<Read>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PlanField {
	pub key: String,
	pub source: FieldSource,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FieldSource {
	Namespace(Vec<PlanField>),
	Read(usize),
	Column(String),
	TypeName(String),
	Introspection(MetaField),
}

#[derive(Debug, Clone, PartialEq)]
pub struct MetaField {
	pub key: String,
	pub name: String,
	pub type_name: Option<String>,
	pub include_deprecated: bool,
	pub fields: Vec<MetaField>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Read {
	pub path: Vec<String>,
	pub link: Option<ParentLink>,
	pub rql: String,
	pub params: Vec<(String, Value)>,
	pub fields: Vec<PlanField>,
	pub skip: u64,
	pub first: Option<u64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ParentLink {
	pub parent: usize,
	pub parent_column: String,
	pub child_column: String,
	pub cardinality: RelationshipCardinality,
	pub junction: Option<JunctionRead>,
	pub reads_whole_table: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct JunctionRead {
	pub rql: String,
	pub parent_column: String,
	pub child_column: String,
	pub reads_whole_table: bool,
}
