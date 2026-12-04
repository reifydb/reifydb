// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod tiers;
pub mod typed;

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	default,
	interface::catalog::flow::OperatorId,
	key::operator::state::{group::GroupId, mask::KeyspaceMask},
};
use reifydb_store::{
	coverage::plan::gap_guard::GapGuard,
	tier::range::{RangeConfig, coverage_intervals::CoverageIntervals},
};
use reifydb_value::byte_size::ByteSize;

use crate::range::tiers::{RangeKeyspaceMetrics, RangeTiers};

#[derive(Clone, Copy, Debug)]
pub struct OperatorRangeConfig {
	pub tier_bytes: Option<ByteSize>,
	pub gap_guard: GapGuard,
}

impl OperatorRangeConfig {
	pub fn testing() -> Self {
		Self {
			tier_bytes: Some(default::store::OPERATOR_RANGE_TIER_TESTING),
			gap_guard: GapGuard::DEFAULT,
		}
	}
}

impl From<OperatorRangeConfig> for RangeConfig {
	fn from(config: OperatorRangeConfig) -> Self {
		Self {
			shard_bytes: config.tier_bytes,
			shards: 1,
			gap_guard: config.gap_guard,
			coverage_bytes: None,
			coverage_intervals: CoverageIntervals::DEFAULT,
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TypedPartition {
	pub operator: OperatorId,
	pub group: GroupId,
}

pub trait RangeSink: Send + Sync + 'static {
	fn lookup(&self, operator: OperatorId, key: &EncodedKey) -> Option<Option<EncodedPodRow>>;

	fn insert(&self, operator: OperatorId, key: &EncodedKey, row: EncodedPodRow);

	fn retract_run(&self, operator: OperatorId, keys: &[&EncodedKey]);

	fn invalidate_group(&self, operator: OperatorId, group: GroupId, occupied: KeyspaceMask);

	fn invalidate_operator(&self, operator: OperatorId);

	fn keyspace_metrics(&self) -> Vec<RangeKeyspaceMetrics>;

	fn is_absent(&self) -> bool {
		false
	}
}

pub struct NoRange;

impl RangeSink for NoRange {
	fn lookup(&self, _operator: OperatorId, _key: &EncodedKey) -> Option<Option<EncodedPodRow>> {
		None
	}

	fn insert(&self, _operator: OperatorId, _key: &EncodedKey, _row: EncodedPodRow) {}

	fn retract_run(&self, _operator: OperatorId, _keys: &[&EncodedKey]) {}

	fn invalidate_group(&self, _operator: OperatorId, _group: GroupId, _occupied: KeyspaceMask) {}

	fn invalidate_operator(&self, _operator: OperatorId) {}

	fn keyspace_metrics(&self) -> Vec<RangeKeyspaceMetrics> {
		Vec::new()
	}

	fn is_absent(&self) -> bool {
		true
	}
}

#[derive(Clone)]
pub enum OperatorRangeTier {
	Absent,
	Standard(RangeTiers),
}

impl OperatorRangeTier {
	pub fn standard(tiers: Option<RangeTiers>) -> Self {
		match tiers {
			Some(tiers) => OperatorRangeTier::Standard(tiers),
			None => OperatorRangeTier::Absent,
		}
	}

	pub fn tiers(&self) -> Option<&RangeTiers> {
		match self {
			OperatorRangeTier::Absent => None,
			OperatorRangeTier::Standard(tiers) => Some(tiers),
		}
	}

	pub fn lookup_run(&self, operator: OperatorId, keys: &[&EncodedKey]) -> Vec<Option<Option<EncodedPodRow>>> {
		match self {
			OperatorRangeTier::Absent => vec![None; keys.len()],
			OperatorRangeTier::Standard(tiers) => tiers.lookup_run(operator, keys),
		}
	}

	pub fn overwrite_run(&self, operator: OperatorId, rows: &[(&EncodedKey, &EncodedPodRow)]) {
		if let OperatorRangeTier::Standard(tiers) = self {
			tiers.overwrite_run(operator, rows);
		}
	}

	pub fn insert_run(&self, operator: OperatorId, rows: &[(&EncodedKey, &EncodedPodRow)]) {
		if let OperatorRangeTier::Standard(tiers) = self {
			tiers.insert_run(operator, rows);
		}
	}

	pub fn mark_deleted_run(&self, operator: OperatorId, keys: &[&EncodedKey]) {
		if let OperatorRangeTier::Standard(tiers) = self {
			tiers.mark_deleted_run(operator, keys);
		}
	}
}

impl RangeSink for OperatorRangeTier {
	fn lookup(&self, operator: OperatorId, key: &EncodedKey) -> Option<Option<EncodedPodRow>> {
		match self {
			OperatorRangeTier::Absent => None,
			OperatorRangeTier::Standard(tiers) => tiers.lookup(operator, key),
		}
	}

	fn insert(&self, operator: OperatorId, key: &EncodedKey, row: EncodedPodRow) {
		if let OperatorRangeTier::Standard(tiers) = self {
			tiers.insert(operator, key, row);
		}
	}

	fn retract_run(&self, operator: OperatorId, keys: &[&EncodedKey]) {
		if let OperatorRangeTier::Standard(tiers) = self {
			tiers.retract_run(operator, keys);
		}
	}

	fn invalidate_group(&self, operator: OperatorId, group: GroupId, occupied: KeyspaceMask) {
		if let OperatorRangeTier::Standard(tiers) = self {
			tiers.invalidate_group(operator, group, occupied);
		}
	}

	fn invalidate_operator(&self, operator: OperatorId) {
		if let OperatorRangeTier::Standard(tiers) = self {
			tiers.invalidate_operator(operator);
		}
	}

	fn keyspace_metrics(&self) -> Vec<RangeKeyspaceMetrics> {
		match self {
			OperatorRangeTier::Absent => Vec::new(),
			OperatorRangeTier::Standard(tiers) => tiers.keyspace_metrics(),
		}
	}

	fn is_absent(&self) -> bool {
		matches!(self, Self::Absent)
	}
}

#[cfg(test)]
mod tests;
