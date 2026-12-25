// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::{encode_u64, encode_u64_asc, encoded::EncodedKey, serializer::KeySerializer};
use reifydb_value::value::{partition::Partition, row_number::RowNumber};

use super::sorted::encode_sort_run;
use crate::{
	interface::catalog::{object::ObjectId, storage::StorageId},
	key::{partition::extend_partition, sort_run::SortRun, tag::KeyTag},
};

pub struct RowKeys {
	storage: [u8; 9],
}

impl RowKeys {
	pub fn new(storage: StorageId) -> Self {
		let object = ObjectId::from(storage);
		let mut bytes = [0; 9];
		bytes[0] = object.type_tag();
		bytes[1..].copy_from_slice(&encode_u64(object.as_u64()));
		Self {
			storage: bytes,
		}
	}

	#[inline]
	pub fn key(&self, partition: Option<&Partition>, run: Option<&SortRun>, row: RowNumber) -> EncodedKey {
		let tag = match (partition, run) {
			(None, None) => KeyTag::Row,
			(None, Some(_)) => KeyTag::SortedViewRow,
			(Some(_), None) => KeyTag::PartitionedRow,
			(Some(_), Some(_)) => KeyTag::PartitionedSortedViewRow,
		};
		let mut key = KeySerializer::new();
		key.extend_u8(tag as u8).extend_raw(&self.storage);
		if let Some(partition) = partition {
			extend_partition(&mut key, partition);
		}
		match run {
			Some(run) => {
				encode_sort_run(run.as_slice(), &mut key);
				key.extend_raw(&encode_u64_asc(row.0));
			}
			None => {
				key.extend_u64(row.0);
			}
		}
		key.to_encoded_key()
	}
}
