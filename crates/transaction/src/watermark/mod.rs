// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_model::{
	interface::catalog::object::ObjectId,
	key::{any::TaggedKey, event_time_watermark::EventTimeWatermarkKey, output_watermark::OutputWatermarkKey},
};
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::error::TransactionError;

pub mod map;
pub mod store;

pub trait WatermarkKey {
	fn key(object: ObjectId) -> TaggedKey;

	fn object(key: &EncodedKey) -> Option<ObjectId>;

	fn range() -> EncodedKeyRange;
}

pub trait WatermarkValue: Copy + Send + Sync + 'static {
	fn merge(current: Self, provisional: bool, next: Self) -> Option<Self>;

	fn encode(&self) -> Vec<u8>;

	fn decode(bytes: &[u8]) -> Result<Self, ValueError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HydrateRule {
	Floor,
	Provisional,
}

impl WatermarkKey for OutputWatermarkKey {
	fn key(object: ObjectId) -> TaggedKey {
		OutputWatermarkKey::new(object).into()
	}

	fn object(key: &EncodedKey) -> Option<ObjectId> {
		OutputWatermarkKey::decode(key).map(|key| key.object)
	}

	fn range() -> EncodedKeyRange {
		OutputWatermarkKey::full_scan().encode()
	}
}

impl WatermarkKey for EventTimeWatermarkKey {
	fn key(object: ObjectId) -> TaggedKey {
		EventTimeWatermarkKey::new(object).into()
	}

	fn object(key: &EncodedKey) -> Option<ObjectId> {
		EventTimeWatermarkKey::decode(key).map(|key| key.object)
	}

	fn range() -> EncodedKeyRange {
		EventTimeWatermarkKey::full_scan().encode()
	}
}

impl WatermarkValue for DateTime {
	fn merge(current: Self, _provisional: bool, next: Self) -> Option<Self> {
		(next > current).then_some(next)
	}

	fn encode(&self) -> Vec<u8> {
		self.to_nanos().to_be_bytes().to_vec()
	}

	fn decode(bytes: &[u8]) -> Result<Self, ValueError> {
		let width: [u8; 8] = bytes.try_into().map_err(|_| TransactionError::WatermarkValueWidth {
			expected: 8,
			actual: bytes.len(),
		})?;
		Ok(DateTime::from_nanos(i64::from_be_bytes(width)))
	}
}

#[cfg(test)]
mod tests;
