// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, reader::Reader};
use reifydb_core::{
	interface::{
		catalog::metrics::{MetricsId, storage::MultiStorageMetrics},
		store::Tier,
	},
	key::metric::MetricStorageKey,
};

pub fn encode_storage_stats_key(tier: Tier, id: MetricsId) -> EncodedKey {
	MetricStorageKey::encoded(tier, id)
}

pub fn storage_stats_key_prefix() -> EncodedKey {
	MetricStorageKey::prefix()
}

pub fn decode_storage_stats_key(key: &[u8]) -> Option<(Tier, MetricsId)> {
	let key = MetricStorageKey::decode(&EncodedKey::new(key))?;
	Some((key.tier, key.id))
}

pub const STORAGE_STATS_SIZE: usize = 48;

pub fn encode_storage_stats(stats: &MultiStorageMetrics) -> Vec<u8> {
	let mut buf = Vec::with_capacity(STORAGE_STATS_SIZE);
	buf.extend_from_slice(&stats.estimated_current_key_bytes.to_le_bytes());
	buf.extend_from_slice(&stats.estimated_current_value_bytes.to_le_bytes());
	buf.extend_from_slice(&stats.estimated_historical_key_bytes.to_le_bytes());
	buf.extend_from_slice(&stats.estimated_historical_value_bytes.to_le_bytes());
	buf.extend_from_slice(&stats.estimated_current_count.to_le_bytes());
	buf.extend_from_slice(&stats.estimated_historical_count.to_le_bytes());
	buf
}

pub fn decode_storage_stats(bytes: &[u8]) -> Option<MultiStorageMetrics> {
	let mut r = Reader::new(bytes);
	Some(MultiStorageMetrics {
		estimated_current_key_bytes: r.u64().ok()?,
		estimated_current_value_bytes: r.u64().ok()?,
		estimated_historical_key_bytes: r.u64().ok()?,
		estimated_historical_value_bytes: r.u64().ok()?,
		estimated_current_count: r.u64().ok()?,
		estimated_historical_count: r.u64().ok()?,
	})
}

#[cfg(test)]
pub mod tests;
