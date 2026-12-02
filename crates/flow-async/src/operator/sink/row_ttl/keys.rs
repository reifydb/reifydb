// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	key::{
		any::TaggedKey,
		operator::{
			keyspace::row_ttl::{
				PartitionedRowTtlArm, PartitionedRowTtlArmKey, PartitionedRowTtlEntry,
				PartitionedRowTtlEntryKey, PartitionedRowTtlForward, PartitionedRowTtlForwardKey,
				RowTtlArm, RowTtlArmKey, RowTtlEntry, RowTtlEntryKey, RowTtlForward, RowTtlForwardKey,
			},
			state::{GroupStateKey, group::GroupId},
		},
		typed::direction::Asc,
	},
	state::typed::{SuffixBytes, typed_key},
};
use reifydb_value::{
	error::ValueError,
	value::{datetime::DateTime, partition::Partition, row_number::RowNumber},
};

use crate::{error::FlowAsyncError, operator::sink::row_ttl::RowTtl};

impl RowTtl {
	pub(crate) fn decode_entry(&self, key: &TaggedKey) -> Option<(DateTime, Option<Partition>, RowNumber)> {
		let TaggedKey::OperatorState(decoded) = key else {
			return None;
		};
		if self.partitioned {
			let entry = PartitionedRowTtlEntryKey::from_suffix_bytes(&decoded.suffix)?;
			Some((entry.due.0, Some(entry.partition.0), entry.row.0))
		} else {
			let entry = RowTtlEntryKey::from_suffix_bytes(&decoded.suffix)?;
			Some((entry.due.0, None, entry.row.0))
		}
	}

	pub(crate) fn entry_key(&self, partition: Option<Partition>, due: DateTime, row: RowNumber) -> GroupStateKey {
		match partition {
			Some(partition) => typed_key::<PartitionedRowTtlEntry>(
				GroupId::ROOT,
				&PartitionedRowTtlEntryKey {
					partition: Asc(partition),
					due: Asc(due),
					row: Asc(row),
				},
			),
			None => typed_key::<RowTtlEntry>(
				GroupId::ROOT,
				&RowTtlEntryKey {
					due: Asc(due),
					row: Asc(row),
				},
			),
		}
	}

	pub(crate) fn forward_key(&self, partition: Option<Partition>, row: RowNumber) -> GroupStateKey {
		match partition {
			Some(partition) => typed_key::<PartitionedRowTtlForward>(
				GroupId::ROOT,
				&PartitionedRowTtlForwardKey {
					partition: Asc(partition),
					row: Asc(row),
				},
			),
			None => typed_key::<RowTtlForward>(
				GroupId::ROOT,
				&RowTtlForwardKey {
					row: Asc(row),
				},
			),
		}
	}

	pub(crate) fn arm_key(&self, partition: Option<Partition>) -> GroupStateKey {
		match partition {
			Some(partition) => typed_key::<PartitionedRowTtlArm>(
				GroupId::ROOT,
				&PartitionedRowTtlArmKey {
					partition: Asc(partition),
				},
			),
			None => typed_key::<RowTtlArm>(GroupId::ROOT, &RowTtlArmKey {}),
		}
	}

	pub(crate) fn timer_key(&self, partition: Option<Partition>) -> EncodedKey {
		match partition {
			Some(partition) => EncodedKey::new(
				PartitionedRowTtlArmKey {
					partition: Asc(partition),
				}
				.to_suffix_bytes(),
			),
			None => EncodedKey::new(Vec::new()),
		}
	}

	pub(crate) fn timer_partition(&self, key: &EncodedKey) -> Result<Option<Partition>, ValueError> {
		if !self.partitioned {
			return Ok(None);
		}
		PartitionedRowTtlArmKey::from_suffix_bytes(key.as_slice()).map(|key| Some(key.partition.0)).ok_or_else(
			|| {
				ValueError::from(FlowAsyncError::Decode {
					state: "RowTtlArm",
					cause: "a row ttl timer key must decode as a partition".to_string(),
				})
			},
		)
	}
}
