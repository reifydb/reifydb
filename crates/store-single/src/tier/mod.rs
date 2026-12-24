// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod commit;
pub mod persistent;

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{error::ValueError, util::cowvec::CowVec};

#[derive(Debug, Clone)]
pub struct RawEntry {
	pub key: EncodedKey,
	pub value: Option<CowVec<u8>>,
}

#[derive(Debug, Clone)]
pub struct RangeBatch {
	pub entries: Vec<RawEntry>,

	pub has_more: bool,
}

impl RangeBatch {
	pub fn empty() -> Self {
		Self {
			entries: Vec::new(),
			has_more: false,
		}
	}

	pub fn is_empty(&self) -> bool {
		self.entries.is_empty()
	}
}

pub type RangeCursor = reifydb_model::interface::store::cursor::RangeCursor;

pub trait TierStorage: Send + Sync + Clone + 'static {
	fn get(&self, ctx: &TransactionContext, keys: &[&[u8]]) -> Result<Vec<Option<CowVec<u8>>>, ValueError>;

	fn get_with_tombstone(
		&self,
		ctx: &TransactionContext,
		keys: &[&[u8]],
	) -> Result<Vec<Option<Option<CowVec<u8>>>>, ValueError>;

	fn set(&self, entries: Vec<(EncodedKey, Option<CowVec<u8>>)>) -> Result<(), ValueError>;

	fn range_next(
		&self,
		ctx: &TransactionContext,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError>;

	fn range_rev_next(
		&self,
		ctx: &TransactionContext,
		cursor: &mut RangeCursor,
		start: Bound<&[u8]>,
		end: Bound<&[u8]>,
		batch_size: usize,
	) -> Result<RangeBatch, ValueError>;

	fn ensure_table(&self) -> Result<(), ValueError>;

	fn clear_table(&self) -> Result<(), ValueError>;
}

pub trait TierBackend: TierStorage {}
