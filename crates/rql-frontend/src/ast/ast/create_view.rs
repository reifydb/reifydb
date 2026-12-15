// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::queue::{QueueDispatch, QueueDone, QueueRetry};

use crate::{
	ast::{
		ast::{
			AstStatement,
			column::AstColumnToCreate,
			create_object::{
				AstPartitionColumn, AstQueueDispatch, AstQueueDone, AstQueueRetry, AstRowSettings,
			},
			query::AstOperatorWithEntry,
		},
		identifier::{MaybeQualifiedDeferredViewIdentifier, MaybeQualifiedTransactionalViewIdentifier},
	},
	token::token::Token,
};

#[derive(Debug)]
pub struct AstSubQuery<'bump> {
	pub token: Token<'bump>,
	pub statement: AstStatement<'bump>,
}

#[derive(Debug)]
pub enum AstViewStorageKind {
	Table {
		partition_by: Vec<AstPartitionColumn>,
	},
	RingBuffer {
		capacity: u64,
		partition_by: Vec<AstPartitionColumn>,
	},
	Series {
		key_column: String,
		precision: Option<AstTimestampPrecision>,
		partition_by: Vec<AstPartitionColumn>,
	},
	Queue {
		partition_by: Vec<AstPartitionColumn>,
		dispatch: QueueDispatch,
		done: QueueDone,
		retry: QueueRetry,
	},
}

#[derive(Debug)]
pub struct AstQueueViewOptions<'bump> {
	pub dispatch: AstQueueDispatch<'bump>,
	pub done: Option<AstQueueDone<'bump>>,
	pub retry: Option<AstQueueRetry<'bump>>,
}

#[derive(Debug, Default)]
pub struct AstQueueOptions<'bump> {
	pub partition_by: Vec<AstPartitionColumn>,
	pub dispatch: Option<AstQueueDispatch<'bump>>,
	pub done: Option<AstQueueDone<'bump>>,
	pub retry: Option<AstQueueRetry<'bump>>,
}

#[derive(Debug, Clone, Copy)]
pub enum AstTimestampPrecision {
	Second,
	Millisecond,
	Microsecond,
	Nanosecond,
}

#[derive(Debug)]
pub struct AstCreateDeferredView<'bump> {
	pub token: Token<'bump>,
	pub view: MaybeQualifiedDeferredViewIdentifier<'bump>,
	pub columns: Vec<AstColumnToCreate<'bump>>,
	pub as_clause: Option<AstStatement<'bump>>,
	pub storage_kind: AstViewStorageKind,
	pub settings: Option<AstRowSettings<'bump>>,
	pub queue: Option<AstQueueViewOptions<'bump>>,
}

#[derive(Debug)]
pub struct AstCreateDurableSubscription<'bump> {
	pub token: Token<'bump>,
	pub subscription: MaybeQualifiedDeferredViewIdentifier<'bump>,
	pub columns: Vec<AstColumnToCreate<'bump>>,
	pub queue: AstQueueOptions<'bump>,
	pub as_clause: AstStatement<'bump>,
}

#[derive(Debug)]
pub struct AstCreateDeferredWindowedViewGroup<'bump> {
	pub token: Token<'bump>,
	pub group: MaybeQualifiedDeferredViewIdentifier<'bump>,
	pub columns: Vec<AstColumnToCreate<'bump>>,
	pub storage_kind: AstViewStorageKind,
	pub members: Vec<AstWindowedViewGroupMember<'bump>>,
	pub as_clauses: Vec<AstStatement<'bump>>,
}

#[derive(Debug)]
pub struct AstWindowedViewGroupMember<'bump> {
	pub token: Token<'bump>,
	pub view: MaybeQualifiedDeferredViewIdentifier<'bump>,
	pub duration: AstOperatorWithEntry<'bump>,
	pub pane: Option<AstOperatorWithEntry<'bump>>,
	pub immutable: Option<AstOperatorWithEntry<'bump>>,
	pub settings: Option<AstRowSettings<'bump>>,
}

#[derive(Debug)]
pub struct AstCreateTransactionalView<'bump> {
	pub token: Token<'bump>,
	pub view: MaybeQualifiedTransactionalViewIdentifier<'bump>,
	pub columns: Vec<AstColumnToCreate<'bump>>,
	pub as_clause: Option<AstStatement<'bump>>,
	pub storage_kind: AstViewStorageKind,
	pub settings: Option<AstRowSettings<'bump>>,
}
