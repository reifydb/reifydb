// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{interface::store::EntryKind, key::row::StorageRowKey};
use reifydb_value::util::cowvec::CowVec;

use crate::tier::{point::MultiPointInvalidation, range::PartitionId};

pub struct PreparedCommit {
	pub(crate) tables: Vec<PreparedTable>,
}

pub(crate) struct PreparedTable {
	pub(crate) table: EntryKind,
	pub(crate) rows: Vec<(EncodedKey, Option<CowVec<u8>>)>,
	pub(crate) range: Vec<(usize, PartitionId, StorageRowKey)>,
	pub(crate) point: Option<MultiPointInvalidation>,
}
