// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow::writer::series::SeriesRowAddress;
use reifydb_model::{
	interface::catalog::storage::StorageId,
	key::{any::TaggedKey, row::keys::RowKeys},
	state::row_ttl::address::{BlockRow, RowAddress},
};
use reifydb_value::error::ValueError;

use crate::error::FlowAsyncError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AddressKind {
	Row,
	Series,
	Sorted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeySource {
	pub storage: StorageId,
	pub kind: AddressKind,
	pub partitioned: bool,
}

impl KeySource {
	pub fn address_of(&self, key: &EncodedKey) -> Result<RowAddress, ValueError> {
		let (storage, address) = match (self.kind, self.partitioned, TaggedKey::decode(key)) {
			(AddressKind::Row, false, Some(TaggedKey::Row(key))) => (key.storage, RowAddress::Row),
			(AddressKind::Row, true, Some(TaggedKey::PartitionedRow(key))) => {
				(key.storage, RowAddress::Row)
			}
			(AddressKind::Series, false, Some(TaggedKey::SeriesRow(key))) => {
				(key.storage, RowAddress::Series(key.key))
			}
			(AddressKind::Series, true, Some(TaggedKey::PartitionedSeriesRow(key))) => {
				(key.storage, RowAddress::Series(key.key))
			}
			(AddressKind::Sorted, false, Some(TaggedKey::SortedViewRow(key))) => {
				(key.storage, RowAddress::Sorted(key.run))
			}
			(AddressKind::Sorted, true, Some(TaggedKey::PartitionedSortedViewRow(key))) => {
				(key.storage, RowAddress::Sorted(key.run))
			}
			_ => return Err(self.foreign(key)),
		};
		if storage != self.storage {
			return Err(self.foreign(key));
		}
		Ok(address)
	}

	pub fn key(&self, row: &BlockRow) -> EncodedKey {
		match &row.address {
			RowAddress::Row => RowKeys::new(self.storage).key(row.partition.as_ref(), None, row.row),
			RowAddress::Sorted(run) => {
				RowKeys::new(self.storage).key(row.partition.as_ref(), Some(run), row.row)
			}
			RowAddress::Series(key) => SeriesRowAddress {
				storage: self.storage,
				partition: row.partition.clone(),
				variant_tag: None,
				key: *key,
				sequence: row.row.0,
			}
			.encoded(),
		}
	}

	fn foreign(&self, key: &EncodedKey) -> ValueError {
		ValueError::from(FlowAsyncError::Decode {
			state: "RowTtlViewKey",
			cause: format!("{key:?} is not a view key of {self:?}"),
		})
	}
}

#[cfg(test)]
mod tests;
