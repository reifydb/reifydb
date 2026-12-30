// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{interface::operator::OperatorSlice, marker::Marker, util::ioc::IocContainer, wal::lsn::Lsn};
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	delta::RemoveVisibility,
	interface::catalog::id::{buffer::QueueId, object::ViewId},
	key::any::TaggedKey,
};
use reifydb_runtime::context::clock::Clock;
use reifydb_value::error::ValueError;

use crate::{
	change::RowChange,
	interceptor::{chain::InterceptorChain, transaction::PostCommitInterceptor},
	multi::transaction::MultiTransaction,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Committed {
	pub version: CommitVersion,
	pub lsn: Option<Lsn>,
}

pub trait DeferredFlowCommitApi: Send {
	fn get(&mut self, keys: &[TaggedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError>;

	fn stamp_source(&mut self, source: SourceVersion);

	fn begin_layer(&mut self, source: SourceVersion);

	fn own_queues(&mut self, queues: &mut dyn Iterator<Item = QueueId>);

	fn push_operator_slice(&mut self, slice: OperatorSlice);

	fn set(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError>;

	fn set_absent(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError>;

	fn remove(&mut self, entries: Vec<(TaggedKey, RemoveVisibility)>) -> Result<(), ValueError>;

	fn know_stored(&mut self, rows: Vec<(TaggedKey, Option<EncodedBytes>)>);

	fn track_row_change(&mut self, changes: &[RowChange]);

	fn attach_view_markers(&mut self, view: ViewId, markers: Vec<Marker>) -> Result<(), ValueError>;

	fn commit(self: Box<Self>) -> Result<Committed, ValueError>;
}

pub struct DeferredFlowCommit(Box<dyn DeferredFlowCommitApi>);

impl DeferredFlowCommit {
	pub fn new(
		multi: MultiTransaction,
		post_commit: InterceptorChain<dyn PostCommitInterceptor + Send + Sync>,
		marker_source: Option<(IocContainer, Clock)>,
	) -> Result<Self, ValueError> {
		multi.begin_deferred_flow_commit(post_commit, marker_source)
	}

	pub fn from_api(api: Box<dyn DeferredFlowCommitApi>) -> Self {
		Self(api)
	}

	pub fn get(&mut self, keys: &[TaggedKey]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		self.0.get(keys)
	}

	pub fn stamp_source(&mut self, source: SourceVersion) {
		self.0.stamp_source(source)
	}

	pub fn begin_layer(&mut self, source: SourceVersion) {
		self.0.begin_layer(source)
	}

	pub fn own_queues(&mut self, queues: impl IntoIterator<Item = QueueId>) {
		self.0.own_queues(&mut queues.into_iter())
	}

	pub fn push_operator_slice(&mut self, slice: OperatorSlice) {
		self.0.push_operator_slice(slice)
	}

	pub fn set(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		self.0.set(entries)
	}

	pub fn set_absent(&mut self, entries: Vec<(TaggedKey, EncodedBytes)>) -> Result<(), ValueError> {
		self.0.set_absent(entries)
	}

	pub fn remove(&mut self, entries: Vec<(TaggedKey, RemoveVisibility)>) -> Result<(), ValueError> {
		self.0.remove(entries)
	}

	pub fn know_stored(&mut self, rows: Vec<(TaggedKey, Option<EncodedBytes>)>) {
		self.0.know_stored(rows)
	}

	pub fn track_row_change(&mut self, changes: &[RowChange]) {
		self.0.track_row_change(changes)
	}

	pub fn attach_view_markers(&mut self, view: ViewId, markers: Vec<Marker>) -> Result<(), ValueError> {
		self.0.attach_view_markers(view, markers)
	}

	pub fn commit(self) -> Result<Committed, ValueError> {
		self.0.commit()
	}
}
