// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	key::{operator::keyspace::row_ttl::RowTtlTimerKey, typed::direction::Asc},
	state::typed::SuffixBytes,
};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::{error::FlowAsyncError, operator::sink::row_ttl::RowTtl};

impl RowTtl {
	pub(crate) fn timer_key(&self, partition: &Option<Partition>) -> EncodedKey {
		match partition {
			Some(partition) => EncodedKey::new(
				RowTtlTimerKey {
					partition: Asc(partition.clone()),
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
		RowTtlTimerKey::from_suffix_bytes(key.as_slice()).map(|key| Some(key.partition.0)).ok_or_else(|| {
			ValueError::from(FlowAsyncError::Decode {
				state: "RowTtlTimer",
				cause: "a row ttl timer key must decode as a partition".to_string(),
			})
		})
	}
}
