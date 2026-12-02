// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};

use crate::{error::StoreOperatorError, types::OperatorBatch};

pub(crate) mod group_cursor;
pub(crate) mod keyspace;
pub(crate) mod persistent;
pub(crate) mod tier;

pub(crate) type Page = Vec<(EncodedKey, EncodedPodRow)>;

pub(crate) trait PageSource {
	fn next_page(&mut self, limit: u64) -> Result<Page, StoreOperatorError>;

	fn is_exhausted(&self) -> bool;
}

fn decoded(batch: OperatorBatch) -> Vec<(EncodedKey, EncodedPodRow)> {
	batch.items.into_iter().map(|(key, row)| (key.into_encoded(), row)).collect()
}

pub(crate) struct ExhaustedPager;

impl PageSource for ExhaustedPager {
	fn next_page(&mut self, _limit: u64) -> Result<Page, StoreOperatorError> {
		Ok(Vec::new())
	}

	fn is_exhausted(&self) -> bool {
		true
	}
}
