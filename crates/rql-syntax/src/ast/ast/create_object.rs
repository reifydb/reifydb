// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::ast::{
	ast::{
		Ast,
		column::{AstColumnToCreate, AstType},
		create_view::AstTimestampPrecision,
		token::AstToken,
	},
	identifier::{
		MaybeQualifiedDictionaryIdentifier, MaybeQualifiedNamespaceIdentifier,
		MaybeQualifiedProcedureIdentifier, MaybeQualifiedQueueIdentifier, MaybeQualifiedRingBufferIdentifier,
		MaybeQualifiedSeriesIdentifier, MaybeQualifiedSumTypeIdentifier, MaybeQualifiedTableIdentifier,
		MaybeQualifiedTestIdentifier,
	},
};

#[derive(Debug, Clone, PartialEq)]
pub struct AstCreateNamespace {
	pub token: Fragment,
	pub namespace: MaybeQualifiedNamespaceIdentifier,
	pub if_not_exists: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstCreateRemoteNamespace {
	pub token: Fragment,
	pub namespace: MaybeQualifiedNamespaceIdentifier,
	pub if_not_exists: bool,
	pub grpc: Fragment,
	pub token_value: Option<Fragment>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstTtl {
	pub duration: AstToken,
	pub anchor: Option<Fragment>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstDurability {
	pub word: Fragment,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstEvictionVisibility {
	pub word: Fragment,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AstRunAs {
	#[default]
	Caller,
	System,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstRowSettings {
	pub ttl: AstTtl,
	pub ttl_eviction: Option<AstEvictionVisibility>,
}

#[derive(Debug, Default, PartialEq)]
pub struct AstColumnSettings {
	pub encoding: Option<AstSeriesEncoding>,
}

#[derive(Debug, PartialEq)]
pub struct AstSeriesEncoding {
	pub name: Fragment,
	pub params: Vec<(Fragment, Fragment)>,
}

#[derive(Debug, Default, PartialEq)]
pub enum AstTimeDeclaration {
	#[default]
	Undeclared,
	Event {
		keyword: Fragment,
		column: Fragment,
	},
	Processing(Fragment),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AstPartitionForm {
	Bare,
	Id,
	Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AstPartitionColumn {
	pub name: String,
	pub form: AstPartitionForm,
}

#[derive(Debug, Default, PartialEq)]
pub struct AstViewWithClause {
	pub settings: Option<AstRowSettings>,
	pub partition_by: Vec<AstPartitionColumn>,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateSeries {
	pub token: Fragment,
	pub series: MaybeQualifiedSeriesIdentifier,
	pub columns: Vec<AstColumnToCreate>,
	pub tag: Option<MaybeQualifiedSumTypeIdentifier>,
	pub key: Option<Fragment>,
	pub precision: Option<AstTimestampPrecision>,
	pub partition_by: Vec<AstPartitionColumn>,
	pub settings: Option<AstRowSettings>,
	pub durability: Option<AstDurability>,
	pub time_declaration: AstTimeDeclaration,
	pub column: Option<AstColumnSettings>,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateTable {
	pub token: Fragment,
	pub table: MaybeQualifiedTableIdentifier,
	pub if_not_exists: bool,
	pub columns: Vec<AstColumnToCreate>,
	pub partition_by: Vec<AstPartitionColumn>,
	pub settings: Option<AstRowSettings>,
	pub durability: Option<AstDurability>,
	pub time_declaration: AstTimeDeclaration,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateProcedure {
	pub token: Fragment,
	pub name: MaybeQualifiedProcedureIdentifier,
	pub params: Vec<AstProcedureParam>,
	pub body: Vec<Ast>,
	pub body_source: String,
	pub is_test: bool,
	pub run_as: AstRunAs,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateTest {
	pub token: Fragment,
	pub name: MaybeQualifiedTestIdentifier,
	pub cases: Option<String>,
	pub body: Vec<Ast>,
	pub body_source: String,
}

#[derive(Debug, PartialEq)]
pub enum AstRunTests {
	All {
		token: Fragment,
	},
	Namespace {
		token: Fragment,
		namespace: MaybeQualifiedNamespaceIdentifier,
	},
	Single {
		token: Fragment,
		test: MaybeQualifiedTestIdentifier,
	},
}

impl AstRunTests {
	pub fn token(&self) -> &Fragment {
		match self {
			AstRunTests::All {
				token,
			} => token,
			AstRunTests::Namespace {
				token,
				..
			} => token,
			AstRunTests::Single {
				token,
				..
			} => token,
		}
	}
}

#[derive(Debug, PartialEq)]
pub struct AstProcedureParam {
	pub name: Fragment,
	pub param_type: AstType,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateRingBuffer {
	pub token: Fragment,
	pub ringbuffer: MaybeQualifiedRingBufferIdentifier,
	pub columns: Vec<AstColumnToCreate>,
	pub capacity: u64,
	pub partition_by: Vec<AstPartitionColumn>,
	pub settings: Option<AstRowSettings>,
	pub durability: Option<AstDurability>,
	pub time_declaration: AstTimeDeclaration,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateQueue {
	pub token: Fragment,
	pub queue: MaybeQualifiedQueueIdentifier,
	pub columns: Vec<AstColumnToCreate>,
	pub partition_by: Vec<AstPartitionColumn>,
	pub dispatch: AstQueueDispatch,
	pub deduplicate: Option<AstQueueDeduplicate>,
	pub done: Option<AstQueueDone>,
	pub retry: Option<AstQueueRetry>,
	pub time_declaration: AstTimeDeclaration,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstQueueDispatch {
	Fifo(AstQueueFifo),
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstQueueFifo {
	pub token: Fragment,
	pub ordered_by: Option<Fragment>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstQueueDeduplicate {
	pub token: Fragment,
	pub by: Vec<Fragment>,
	pub ttl: Option<AstToken>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstQueueDone {
	pub ttl: Option<AstToken>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstQueueRetry {
	pub attempts: Option<Fragment>,
	pub backoff: Option<AstToken>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstCreateDictionary {
	pub token: Fragment,
	pub if_not_exists: bool,
	pub dictionary: MaybeQualifiedDictionaryIdentifier,
	pub value_type: AstType,
	pub id_type: AstType,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateSumType {
	pub token: Fragment,
	pub if_not_exists: bool,
	pub name: MaybeQualifiedSumTypeIdentifier,
	pub variants: Vec<AstVariant>,
}

#[derive(Debug, PartialEq)]
pub struct AstVariant {
	pub name: Fragment,
	pub columns: Vec<AstColumnToCreate>,
}
