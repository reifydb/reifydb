// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod announce;
pub mod queue_view;
pub mod ringbuffer_view;
pub mod row_ttl;
pub mod series_view;
pub mod view;

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow::operator::source::decode_change_keeping;
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	interface::{
		catalog::{column::Column, flow::OperatorId},
		change::Change,
		flow::OperatorCapability,
	},
	internal_error,
};
use reifydb_value::error::ValueError;

use crate::{
	operator::{OperatorOutput, sink::row_ttl::source::KeySource},
	transaction::deferred::DeferredTransaction,
};

pub trait DurableSink: Send {
	fn id(&self) -> OperatorId;

	fn capabilities(&self) -> &[OperatorCapability];

	fn apply(&mut self, txn: &mut DeferredTransaction, change: Change) -> Result<Change, ValueError>;

	fn on_timer(
		&mut self,
		_txn: &mut DeferredTransaction,
		_timer: Timer,
	) -> Result<Option<OperatorOutput>, ValueError> {
		Ok(None)
	}

	fn row_keys(&self) -> Option<KeySource> {
		None
	}
}

pub type BoxedDurableSink = Box<dyn DurableSink>;

pub(crate) fn decoded_input(
	txn: &mut DeferredTransaction,
	operator: OperatorId,
	layout: Option<&RowLayout>,
	change: Change,
	kept: &[Column],
) -> Result<(RowLayout, Change), ValueError> {
	let layout = layout.ok_or_else(|| internal_error!("sink {} has no input layout", operator.0))?;
	decode_change_keeping(txn, layout, change, kept)
}

#[cfg(test)]
mod tests;
