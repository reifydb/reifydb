// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::{
	interface::catalog::object::ObjectId,
	key::{any::TaggedKey, event_time_watermark::EventTimeWatermarkKey, output_watermark::OutputWatermarkKey},
};
use reifydb_value::error::ValueError;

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

#[cfg(test)]
mod tests;
