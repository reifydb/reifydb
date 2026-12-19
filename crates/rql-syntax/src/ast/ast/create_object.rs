// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{partition::PartitionColumn, procedure::RunAs, ringbuffer::EvictionVisibility};

use crate::{
	ast::{
		ast::{
			Ast,
			column::{AstColumnToCreate, AstType},
			create_view::AstTimestampPrecision,
		},
		identifier::{
			MaybeQualifiedDictionaryIdentifier, MaybeQualifiedNamespaceIdentifier,
			MaybeQualifiedProcedureIdentifier, MaybeQualifiedQueueIdentifier,
			MaybeQualifiedRingBufferIdentifier, MaybeQualifiedSeriesIdentifier,
			MaybeQualifiedSumTypeIdentifier, MaybeQualifiedTableIdentifier, MaybeQualifiedTestIdentifier,
		},
	},
	bump::BumpFragment,
	token::token::Token,
};

#[derive(Debug, Clone, PartialEq)]
pub struct AstCreateNamespace<'bump> {
	pub token: Token<'bump>,
	pub namespace: MaybeQualifiedNamespaceIdentifier<'bump>,
	pub if_not_exists: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstCreateRemoteNamespace<'bump> {
	pub token: Token<'bump>,
	pub namespace: MaybeQualifiedNamespaceIdentifier<'bump>,
	pub if_not_exists: bool,
	pub grpc: BumpFragment<'bump>,
	pub token_value: Option<BumpFragment<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstTtl<'bump> {
	pub duration: Token<'bump>,
	pub anchor: Option<Token<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstPersistent<'bump> {
	pub value: bool,
	pub token: Token<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstRowSettings<'bump> {
	pub ttl: Option<AstTtl<'bump>>,
	pub persistent: Option<AstPersistent<'bump>>,
	pub ttl_eviction: EvictionVisibility,
}

#[derive(Debug, Default)]
pub struct AstColumnSettings<'bump> {
	pub encoding: Option<AstSeriesEncoding<'bump>>,
}

#[derive(Debug)]
pub struct AstSeriesEncoding<'bump> {
	pub name: BumpFragment<'bump>,
	pub params: Vec<(BumpFragment<'bump>, BumpFragment<'bump>)>,
}

#[derive(Debug, Default)]
pub enum AstTimeDeclaration<'bump> {
	#[default]
	Undeclared,
	None(Token<'bump>),
	Event {
		keyword: Token<'bump>,
		column: Token<'bump>,
	},
	Processing(Token<'bump>),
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

impl AstPartitionColumn {
	pub fn to_catalog(&self) -> PartitionColumn {
		match self.form {
			AstPartitionForm::Bare | AstPartitionForm::Id => PartitionColumn::stored(self.name.as_str()),
			AstPartitionForm::Value => PartitionColumn::value(self.name.as_str()),
		}
	}
}

#[derive(Debug, Default)]
pub struct AstViewWithClause<'bump> {
	pub settings: Option<AstRowSettings<'bump>>,
	pub partition_by: Vec<AstPartitionColumn>,
}

#[derive(Debug)]
pub struct AstCreateSeries<'bump> {
	pub token: Token<'bump>,
	pub series: MaybeQualifiedSeriesIdentifier<'bump>,
	pub columns: Vec<AstColumnToCreate<'bump>>,
	pub tag: Option<MaybeQualifiedSumTypeIdentifier<'bump>>,
	pub key: Option<BumpFragment<'bump>>,
	pub precision: Option<AstTimestampPrecision>,
	pub partition_by: Vec<AstPartitionColumn>,
	pub settings: Option<AstRowSettings<'bump>>,
	pub time_declaration: AstTimeDeclaration<'bump>,
	pub column: Option<AstColumnSettings<'bump>>,
}

#[derive(Debug)]
pub struct AstCreateTable<'bump> {
	pub token: Token<'bump>,
	pub table: MaybeQualifiedTableIdentifier<'bump>,
	pub if_not_exists: bool,
	pub columns: Vec<AstColumnToCreate<'bump>>,
	pub partition_by: Vec<AstPartitionColumn>,
	pub settings: Option<AstRowSettings<'bump>>,
	pub time_declaration: AstTimeDeclaration<'bump>,
}

#[derive(Debug)]
pub struct AstCreateProcedure<'bump> {
	pub token: Token<'bump>,
	pub name: MaybeQualifiedProcedureIdentifier<'bump>,
	pub params: Vec<AstProcedureParam<'bump>>,
	pub body: Vec<Ast<'bump>>,
	pub body_source: String,
	pub is_test: bool,
	pub run_as: RunAs,
}

#[derive(Debug)]
pub struct AstCreateTest<'bump> {
	pub token: Token<'bump>,
	pub name: MaybeQualifiedTestIdentifier<'bump>,
	pub cases: Option<String>,
	pub body: Vec<Ast<'bump>>,
	pub body_source: String,
}

#[derive(Debug)]
pub enum AstRunTests<'bump> {
	All {
		token: Token<'bump>,
	},
	Namespace {
		token: Token<'bump>,
		namespace: MaybeQualifiedNamespaceIdentifier<'bump>,
	},
	Single {
		token: Token<'bump>,
		test: MaybeQualifiedTestIdentifier<'bump>,
	},
}

impl<'bump> AstRunTests<'bump> {
	pub fn token(&self) -> &Token<'bump> {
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

#[derive(Debug)]
pub struct AstProcedureParam<'bump> {
	pub name: BumpFragment<'bump>,
	pub param_type: AstType<'bump>,
}

#[derive(Debug)]
pub struct AstCreateRingBuffer<'bump> {
	pub token: Token<'bump>,
	pub ringbuffer: MaybeQualifiedRingBufferIdentifier<'bump>,
	pub columns: Vec<AstColumnToCreate<'bump>>,
	pub capacity: u64,
	pub partition_by: Vec<AstPartitionColumn>,
	pub settings: Option<AstRowSettings<'bump>>,
	pub time_declaration: AstTimeDeclaration<'bump>,
}

#[derive(Debug)]
pub struct AstCreateQueue<'bump> {
	pub token: Token<'bump>,
	pub queue: MaybeQualifiedQueueIdentifier<'bump>,
	pub columns: Vec<AstColumnToCreate<'bump>>,
	pub partition_by: Vec<AstPartitionColumn>,
	pub dispatch: AstQueueDispatch<'bump>,
	pub deduplicate: Option<AstQueueDeduplicate<'bump>>,
	pub done: Option<AstQueueDone<'bump>>,
	pub retry: Option<AstQueueRetry<'bump>>,
	pub time_declaration: AstTimeDeclaration<'bump>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AstQueueDispatch<'bump> {
	Fifo(AstQueueFifo<'bump>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstQueueFifo<'bump> {
	pub token: Token<'bump>,
	pub ordered_by: Option<Token<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstQueueDeduplicate<'bump> {
	pub token: Token<'bump>,
	pub by: Vec<Token<'bump>>,
	pub ttl: Option<Token<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstQueueDone<'bump> {
	pub ttl: Option<Token<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstQueueRetry<'bump> {
	pub attempts: Option<Token<'bump>>,
	pub backoff: Option<Token<'bump>>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AstCreateDictionary<'bump> {
	pub token: Token<'bump>,
	pub if_not_exists: bool,
	pub dictionary: MaybeQualifiedDictionaryIdentifier<'bump>,
	pub value_type: AstType<'bump>,
	pub id_type: AstType<'bump>,
}

#[derive(Debug)]
pub struct AstCreateSumType<'bump> {
	pub token: Token<'bump>,
	pub if_not_exists: bool,
	pub name: MaybeQualifiedSumTypeIdentifier<'bump>,
	pub variants: Vec<AstVariant<'bump>>,
}

#[derive(Debug)]
pub struct AstVariant<'bump> {
	pub name: BumpFragment<'bump>,
	pub columns: Vec<AstColumnToCreate<'bump>>,
}
