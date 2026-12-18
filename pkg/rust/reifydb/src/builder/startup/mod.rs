// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Resolution of the restart-only config keys that must be fixed before the stores exist. Both the
//! commit buffer and the persistent tier are consulted: a value written by a previous run lives only
//! in persistent, and reading the buffer alone would silently fall back to the default.

use reifydb_catalog::{bootstrap::read_configs, error::CatalogError};
use reifydb_core::interface::catalog::config::ConfigKey;
use reifydb_runtime::{context::transaction::TransactionContext, pool::PoolConfig};
use reifydb_store::coverage::plan::gap_guard::GapGuard;
use reifydb_store_commit::store::CommitStore;
use reifydb_store_multi::tier::{persistent::MultiPersistentTier, point::MultiPointConfig, range::MultiRangeConfig};
use reifydb_store_operator::{range::OperatorRangeConfig, resident::ResidentLimits};
use reifydb_value::{
	byte_size::ByteSize,
	error::ValueError,
	value::{Value, duration::Duration},
};

const STARTUP_KEYS: &[ConfigKey] = &[
	ConfigKey::ThreadsAsync,
	ConfigKey::ThreadsSignal,
	ConfigKey::ThreadsStorage,
	ConfigKey::ThreadsRelief,
	ConfigKey::ThreadsFlow,
	ConfigKey::ThreadsSubscription,
	ConfigKey::ThreadsTask,
	ConfigKey::ThreadsCompute,
	ConfigKey::ThreadsMaintenance,
	ConfigKey::MultiPointBufferTotalBytes,
	ConfigKey::MultiRangeBufferTotalBytes,
	ConfigKey::OperatorRangeTierBytes,
	ConfigKey::MultiPointBufferShards,
	ConfigKey::MultiRangeBufferShards,
	ConfigKey::MultiWalAutocheckpoint,
	ConfigKey::OperatorWalAutocheckpoint,
	ConfigKey::OperatorResidentBytes,
	ConfigKey::OperatorDirtyBytes,
	ConfigKey::OperatorResidentFlushEvery,
	ConfigKey::SingleFlushEvery,
	ConfigKey::MultiFlushSliceBytes,
];

pub(crate) struct StartupConfig {
	pub pools: PoolConfig,
	pub multi_point: Option<MultiPointConfig>,
	pub multi_range: Option<MultiRangeConfig>,
	pub operator_range: Option<OperatorRangeConfig>,
	pub multi_wal_autocheckpoint: u32,
	pub operator_wal_autocheckpoint: u32,
	pub operator_resident: ResidentLimits,
	pub operator_flush_interval: Duration,
	pub single_flush_interval: Duration,
}

pub(crate) fn resolve_startup_configs(
	ctx: &TransactionContext,
	buffer: &CommitStore,
	persistent: Option<&MultiPersistentTier>,
	overrides: &[(ConfigKey, Value)],
) -> Result<StartupConfig, ValueError> {
	let persisted = read_configs(ctx, Some(buffer), persistent, STARTUP_KEYS)?;

	let resolve = |key: ConfigKey| -> Value {
		overrides
			.iter()
			.rev()
			.find(|(k, _)| *k == key)
			.and_then(|(_, v)| key.accept(v.clone()).ok())
			.unwrap_or_else(|| persisted[&key].clone())
	};

	let threads = |key: ConfigKey| -> usize {
		match resolve(key) {
			Value::Uint16(v) => v as usize,
			other => panic!("config key {key} expected Uint16, got {other:?}"),
		}
	};

	let uint64 = |key: ConfigKey| -> u64 {
		match resolve(key) {
			Value::Uint64(v) => v,
			other => panic!("config key {key} expected Uint64, got {other:?}"),
		}
	};

	let shard_count = |key: ConfigKey| -> usize {
		match resolve(key) {
			Value::Uint16(v) => v as usize,
			other => panic!("config key {key} expected Uint16, got {other:?}"),
		}
	};

	let duration = |key: ConfigKey| -> Duration {
		match resolve(key) {
			Value::Duration(v) => v,
			other => panic!("config key {key} expected Duration, got {other:?}"),
		}
	};

	let uint64_opt = |key: ConfigKey| -> Option<u64> {
		match resolve(key) {
			Value::Uint64(v) => Some(v),
			Value::None {
				..
			} => None,
			other => panic!("config key {key} expected Uint64 or none, got {other:?}"),
		}
	};

	let pools = PoolConfig {
		signal_threads: threads(ConfigKey::ThreadsSignal),
		storage_threads: threads(ConfigKey::ThreadsStorage),
		relief_threads: threads(ConfigKey::ThreadsRelief),
		flow_threads: threads(ConfigKey::ThreadsFlow),
		subscription_threads: threads(ConfigKey::ThreadsSubscription),
		maintenance_threads: threads(ConfigKey::ThreadsMaintenance),
		task_threads: threads(ConfigKey::ThreadsTask),
		compute_threads: threads(ConfigKey::ThreadsCompute),
		async_threads: threads(ConfigKey::ThreadsAsync),
	};

	let split = |total_key: ConfigKey, shards_key: ConfigKey| -> Result<Option<(ByteSize, usize)>, ValueError> {
		let shards = shard_count(shards_key);
		let Some(total) = uint64_opt(total_key) else {
			return Ok(None);
		};
		if total < shards as u64 {
			return Err(CatalogError::ConfigInvalidValue {
				key: total_key.to_string(),
				reason: format!("total bytes {total} must be at least {shards_key} ({shards})"),
			}
			.into());
		}
		Ok(Some((ByteSize::from_bytes(total), shards)))
	};

	let multi_point = split(ConfigKey::MultiPointBufferTotalBytes, ConfigKey::MultiPointBufferShards)?.map(
		|(total_bytes, shards)| MultiPointConfig {
			total_bytes: Some(total_bytes),
			shards,
		},
	);

	let multi_range = split(ConfigKey::MultiRangeBufferTotalBytes, ConfigKey::MultiRangeBufferShards)?.map(
		|(total_bytes, shards)| MultiRangeConfig {
			total_bytes: Some(total_bytes),
			shards,
			gap_guard: GapGuard::DEFAULT,
		},
	);

	let operator_range = uint64_opt(ConfigKey::OperatorRangeTierBytes).map(|tier_bytes| OperatorRangeConfig {
		tier_bytes: Some(ByteSize::from_bytes(tier_bytes)),
		gap_guard: GapGuard::DEFAULT,
	});

	Ok(StartupConfig {
		pools,
		multi_point,
		multi_range,
		operator_range,
		multi_wal_autocheckpoint: uint64(ConfigKey::MultiWalAutocheckpoint) as u32,
		operator_wal_autocheckpoint: uint64(ConfigKey::OperatorWalAutocheckpoint) as u32,
		operator_resident: ResidentLimits {
			budget: ByteSize::from_bytes(uint64(ConfigKey::OperatorResidentBytes)),
			dirty_budget: ByteSize::from_bytes(uint64(ConfigKey::OperatorDirtyBytes)),
			..ResidentLimits::default()
		},
		operator_flush_interval: duration(ConfigKey::OperatorResidentFlushEvery),
		single_flush_interval: duration(ConfigKey::SingleFlushEvery),
	})
}

#[cfg(test)]
mod tests;
