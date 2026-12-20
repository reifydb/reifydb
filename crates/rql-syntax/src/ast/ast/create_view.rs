// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::fragment::Fragment;

use crate::ast::{
	ast::{
		AstStatement,
		column::AstColumnToCreate,
		create_object::{AstPartitionColumn, AstQueueDispatch, AstQueueDone, AstQueueRetry, AstRowSettings},
		query::AstOperatorWithEntry,
	},
	identifier::{MaybeQualifiedDeferredViewIdentifier, MaybeQualifiedTransactionalViewIdentifier},
};

#[derive(Debug, PartialEq)]
pub struct AstSubQuery {
	pub token: Fragment,
	pub statement: AstStatement,
}

#[derive(Debug, PartialEq)]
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
	},
}

#[derive(Debug, PartialEq)]
pub struct AstQueueViewOptions {
	pub dispatch: AstQueueDispatch,
	pub done: Option<AstQueueDone>,
	pub retry: Option<AstQueueRetry>,
}

#[derive(Debug, Default, PartialEq)]
pub struct AstQueueOptions {
	pub partition_by: Vec<AstPartitionColumn>,
	pub dispatch: Option<AstQueueDispatch>,
	pub done: Option<AstQueueDone>,
	pub retry: Option<AstQueueRetry>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum AstTimestampPrecision {
	Second,
	Millisecond,
	Microsecond,
	Nanosecond,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateDeferredView {
	pub token: Fragment,
	pub view: MaybeQualifiedDeferredViewIdentifier,
	pub columns: Vec<AstColumnToCreate>,
	pub as_clause: Option<AstStatement>,
	pub storage_kind: AstViewStorageKind,
	pub settings: Option<AstRowSettings>,
	pub queue: Option<AstQueueViewOptions>,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateDurableSubscription {
	pub token: Fragment,
	pub subscription: MaybeQualifiedDeferredViewIdentifier,
	pub columns: Vec<AstColumnToCreate>,
	pub queue: AstQueueOptions,
	pub as_clause: AstStatement,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateDeferredWindowedViewGroup {
	pub token: Fragment,
	pub group: MaybeQualifiedDeferredViewIdentifier,
	pub columns: Vec<AstColumnToCreate>,
	pub storage_kind: AstViewStorageKind,
	pub members: Vec<AstWindowedViewGroupMember>,
	pub as_clauses: Vec<AstStatement>,
}

#[derive(Debug, PartialEq)]
pub struct AstWindowedViewGroupMember {
	pub token: Fragment,
	pub view: MaybeQualifiedDeferredViewIdentifier,
	pub duration: AstOperatorWithEntry,
	pub pane: Option<AstOperatorWithEntry>,
	pub immutable: Option<AstOperatorWithEntry>,
	pub settings: Option<AstRowSettings>,
}

#[derive(Debug, PartialEq)]
pub struct AstCreateTransactionalView {
	pub token: Fragment,
	pub view: MaybeQualifiedTransactionalViewIdentifier,
	pub columns: Vec<AstColumnToCreate>,
	pub as_clause: Option<AstStatement>,
	pub storage_kind: AstViewStorageKind,
	pub settings: Option<AstRowSettings>,
}
