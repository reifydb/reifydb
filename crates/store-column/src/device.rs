// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::column_block::{ColumnBlock, ColumnBlockSource};
use reifydb_runtime::io::fs::{Len, Pread};
use reifydb_value::error::ValueError;

use crate::{block::BlockData, persist::BlockHandle};

pub trait Device: Send + Sync + 'static {}

pub trait WriteBlock: Device {
	fn write(&self, key: &BlockFileKey, data: &BlockData) -> Result<(), ValueError>;
}

pub trait OpenBlock: Device {
	type File: Pread + Len;

	fn open(&self, key: &BlockFileKey) -> Result<Option<BlockHandle<Self::File>>, ValueError>;
}

pub trait RemoveBlock: Device {
	fn remove(&self, key: &BlockFileKey) -> Result<(), ValueError>;
}

pub trait ListBlocks: Device {
	fn list(&self) -> Result<Vec<BlockFileKey>, ValueError>;
}

#[derive(Clone)]
pub struct BlockFileKey {
	pub dir: u64,
	pub name: u64,
}

impl BlockFileKey {
	pub fn of(block: &ColumnBlock) -> Self {
		let ColumnBlockSource::Series {
			series_id,
			..
		} = block.source;
		Self {
			dir: series_id.number(),
			name: block.id.0,
		}
	}
}
