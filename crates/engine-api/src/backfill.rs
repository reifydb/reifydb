// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::num::NonZeroU64;

use reifydb_codec::row::layout::RowLayout;
use reifydb_model::interface::change::Change;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanOrder {
	OldestFirst,
	NewestFirst,
}

pub trait BackfillScan: Send {
	fn next(
		&mut self,
		tx: Transaction<'_>,
		batch_size: NonZeroU64,
	) -> Result<Option<(Vec<Change>, RowLayout)>, ValueError>;
}
