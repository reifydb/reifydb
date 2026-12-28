// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_model::interface::catalog::relationship::RelationshipCardinality;
use reifydb_value::value::{
	Value,
	duration::Duration,
	ephemeral_subscription::{hydrate_rows::HydrateRows, rows_max::RowsMax},
};

use crate::document::position::Pos;

pub const KEYS_PARAM: &str = "k";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlanLimits {
	pub reads_max: usize,
	pub meta_fields_max: usize,
}

impl Default for PlanLimits {
	fn default() -> Self {
		Self {
			reads_max: 100,
			meta_fields_max: 10_000,
		}
	}
}

pub type EnumNames = Arc<HashMap<String, String>>;

#[derive(Debug, Clone, PartialEq)]
pub struct ReadPlan {
	pub fields: Vec<PlanField>,
	pub reads: Vec<Read>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum OperationPlan {
	Query(ReadPlan),
	Subscription(SubscriptionPlan),
}

#[derive(Debug, Clone, PartialEq)]
pub struct SubscriptionPlan {
	pub fields: Vec<SubscriptionField>,
	pub options: SubscriptionOptions,
	pub reads: Vec<Read>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct SubscriptionOptions {
	pub hydrate: Option<HydrateRows>,
	pub rows_max: Option<RowsMax>,
	pub throttle: Option<Duration>,
	pub linger: Option<Duration>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SubscriptionField {
	pub key: String,
	pub pos: Pos,
	pub source: SubscriptionSource,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SubscriptionSource {
	Namespace(Vec<SubscriptionField>),
	Changes(Vec<ChangeField>),
	TypeName(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChangeField {
	pub key: String,
	pub pos: Pos,
	pub source: ChangeSource,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ChangeSource {
	Op,
	Id,
	Row(Vec<PlanField>),
	TypeName(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct PlanField {
	pub key: String,
	pub pos: Pos,
	pub source: FieldSource,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FieldSource {
	Namespace(Vec<PlanField>),
	Read(usize),
	Column {
		name: String,
		enum_names: Option<EnumNames>,
	},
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
	pub pos: Pos,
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
