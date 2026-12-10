// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt,
	fmt::{Display, Formatter},
	ops::Deref,
};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Visitor};

#[repr(transparent)]
#[derive(Debug, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash)]
pub struct ColumnId(pub u64);

impl ColumnId {
	pub const REQUEST_HISTORY_TIMESTAMP: ColumnId = ColumnId(1);
	pub const REQUEST_HISTORY_OPERATION: ColumnId = ColumnId(2);
	pub const REQUEST_HISTORY_FINGERPRINT: ColumnId = ColumnId(3);
	pub const REQUEST_HISTORY_TOTAL_DURATION: ColumnId = ColumnId(4);
	pub const REQUEST_HISTORY_COMPUTE_DURATION: ColumnId = ColumnId(5);
	pub const REQUEST_HISTORY_SUCCESS: ColumnId = ColumnId(6);
	pub const REQUEST_HISTORY_STATEMENT_COUNT: ColumnId = ColumnId(7);
	pub const REQUEST_HISTORY_NORMALIZED_RQL: ColumnId = ColumnId(8);

	pub const STATEMENT_STATS_SNAPSHOT_TIMESTAMP: ColumnId = ColumnId(9);
	pub const STATEMENT_STATS_FINGERPRINT: ColumnId = ColumnId(10);
	pub const STATEMENT_STATS_NORMALIZED_RQL: ColumnId = ColumnId(11);
	pub const STATEMENT_STATS_CALLS: ColumnId = ColumnId(12);
	pub const STATEMENT_STATS_TOTAL_DURATION: ColumnId = ColumnId(13);
	pub const STATEMENT_STATS_MEAN_DURATION: ColumnId = ColumnId(14);
	pub const STATEMENT_STATS_MAX_DURATION: ColumnId = ColumnId(15);
	pub const STATEMENT_STATS_TOTAL_ROWS: ColumnId = ColumnId(17);
	pub const STATEMENT_STATS_ERRORS: ColumnId = ColumnId(18);

	pub const RUNTIME_MEMORY_SNAPSHOTS_TS: ColumnId = ColumnId(1024);
	pub const RUNTIME_MEMORY_SNAPSHOTS_SCOPE: ColumnId = ColumnId(1025);
	pub const RUNTIME_MEMORY_SNAPSHOTS_METRIC: ColumnId = ColumnId(1026);
	pub const RUNTIME_MEMORY_SNAPSHOTS_VALUE: ColumnId = ColumnId(1027);
	pub const RUNTIME_MEMORY_SNAPSHOTS_UNIT: ColumnId = ColumnId(1028);
	pub const RUNTIME_MEMORY_SNAPSHOTS_KIND: ColumnId = ColumnId(1029);
	pub const RUNTIME_MVCC_SNAPSHOTS_TS: ColumnId = ColumnId(1030);
	pub const RUNTIME_MVCC_SNAPSHOTS_SCOPE: ColumnId = ColumnId(1031);
	pub const RUNTIME_MVCC_SNAPSHOTS_METRIC: ColumnId = ColumnId(1032);
	pub const RUNTIME_MVCC_SNAPSHOTS_VALUE: ColumnId = ColumnId(1033);
	pub const RUNTIME_MVCC_SNAPSHOTS_UNIT: ColumnId = ColumnId(1034);
	pub const RUNTIME_MVCC_SNAPSHOTS_KIND: ColumnId = ColumnId(1035);
	pub const RUNTIME_OPERATORS_SNAPSHOTS_TS: ColumnId = ColumnId(1036);
	pub const RUNTIME_OPERATORS_SNAPSHOTS_SCOPE: ColumnId = ColumnId(1037);
	pub const RUNTIME_OPERATORS_SNAPSHOTS_METRIC: ColumnId = ColumnId(1038);
	pub const RUNTIME_OPERATORS_SNAPSHOTS_VALUE: ColumnId = ColumnId(1039);
	pub const RUNTIME_OPERATORS_SNAPSHOTS_UNIT: ColumnId = ColumnId(1040);
	pub const RUNTIME_OPERATORS_SNAPSHOTS_KIND: ColumnId = ColumnId(1041);
	pub const INSTRUMENTS_SNAPSHOTS_TS: ColumnId = ColumnId(1042);
	pub const INSTRUMENTS_SNAPSHOTS_SCOPE: ColumnId = ColumnId(1043);
	pub const INSTRUMENTS_SNAPSHOTS_METRIC: ColumnId = ColumnId(1044);
	pub const INSTRUMENTS_SNAPSHOTS_VALUE: ColumnId = ColumnId(1045);
	pub const INSTRUMENTS_SNAPSHOTS_UNIT: ColumnId = ColumnId(1046);
	pub const INSTRUMENTS_SNAPSHOTS_KIND: ColumnId = ColumnId(1047);
	pub const PROFILER_SPANS_SNAPSHOTS_TS: ColumnId = ColumnId(1048);
	pub const PROFILER_SPANS_SNAPSHOTS_CATEGORY: ColumnId = ColumnId(1049);
	pub const PROFILER_SPANS_SNAPSHOTS_SPAN_NAME: ColumnId = ColumnId(1050);
	pub const PROFILER_SPANS_SNAPSHOTS_DIM_1: ColumnId = ColumnId(1051);
	pub const PROFILER_SPANS_SNAPSHOTS_DIM_2: ColumnId = ColumnId(1052);
	pub const PROFILER_SPANS_SNAPSHOTS_CALLS: ColumnId = ColumnId(1053);
	pub const PROFILER_SPANS_SNAPSHOTS_TOTAL: ColumnId = ColumnId(1054);
	pub const PROFILER_SPANS_SNAPSHOTS_P50: ColumnId = ColumnId(1056);
	pub const PROFILER_SPANS_SNAPSHOTS_P75: ColumnId = ColumnId(1057);
	pub const PROFILER_SPANS_SNAPSHOTS_P90: ColumnId = ColumnId(1058);
	pub const PROFILER_SPANS_SNAPSHOTS_P95: ColumnId = ColumnId(1059);
	pub const PROFILER_SPANS_SNAPSHOTS_P98: ColumnId = ColumnId(1060);
	pub const PROFILER_SPANS_SNAPSHOTS_P100: ColumnId = ColumnId(1062);
	pub const PROFILER_SPANS_SNAPSHOTS_INPUT_ROWS: ColumnId = ColumnId(1063);
	pub const PROFILER_SPANS_SNAPSHOTS_OUTPUT_ROWS: ColumnId = ColumnId(1064);
	pub const PROFILER_SPANS_SNAPSHOTS_LOCK_WAIT: ColumnId = ColumnId(1065);
	pub const EPOCH_SNAPSHOTS_TS: ColumnId = ColumnId(1091);
	pub const EPOCH_SNAPSHOTS_SAMPLES: ColumnId = ColumnId(1092);
	pub const EPOCH_SNAPSHOTS_DURABLE_SAMPLES: ColumnId = ColumnId(1093);
	pub const EPOCH_SNAPSHOTS_COVERAGE: ColumnId = ColumnId(1094);
	pub const EPOCH_SNAPSHOTS_GUARANTEED_COVERAGE: ColumnId = ColumnId(1095);
	pub const EPOCH_SNAPSHOTS_PRUNED: ColumnId = ColumnId(1096);
	pub const EPOCH_SNAPSHOTS_UNRESOLVED_LOOKUPS: ColumnId = ColumnId(1097);
	pub const LIFECYCLE_SNAPSHOTS_TS: ColumnId = ColumnId(1098);
	pub const LIFECYCLE_SNAPSHOTS_CLASS: ColumnId = ColumnId(1099);
	pub const LIFECYCLE_SNAPSHOTS_BINDING: ColumnId = ColumnId(1100);
	pub const LIFECYCLE_SNAPSHOTS_FLOOR_VERSION: ColumnId = ColumnId(1101);
	pub const LIFECYCLE_SNAPSHOTS_BACKLOG_HINT: ColumnId = ColumnId(1102);
	pub const LIFECYCLE_SNAPSHOTS_ABANDONED_PARTITION_CLEANUPS: ColumnId = ColumnId(1103);
	pub const LIFECYCLE_SNAPSHOTS_WORK_DONE: ColumnId = ColumnId(1105);
	pub const LIFECYCLE_SNAPSHOTS_SLICES: ColumnId = ColumnId(1106);
	pub const LIFECYCLE_SNAPSHOTS_STUCK_SLICES: ColumnId = ColumnId(1107);
	pub const LIFECYCLE_SNAPSHOTS_BUDGET_EXHAUSTED_SLICES: ColumnId = ColumnId(1108);
	pub const LIFECYCLE_SNAPSHOTS_GATED_SLICES: ColumnId = ColumnId(1109);
	pub const STORAGE_SNAPSHOTS_TS: ColumnId = ColumnId(1110);
	pub const STORAGE_SNAPSHOTS_OBJECT_KIND: ColumnId = ColumnId(1111);
	pub const STORAGE_SNAPSHOTS_ID: ColumnId = ColumnId(1112);
	pub const STORAGE_SNAPSHOTS_NAMESPACE_ID: ColumnId = ColumnId(1113);
	pub const STORAGE_SNAPSHOTS_TIER: ColumnId = ColumnId(1114);
	pub const STORAGE_SNAPSHOTS_LIVE_KEY_BYTES: ColumnId = ColumnId(1115);
	pub const STORAGE_SNAPSHOTS_LIVE_VALUE_BYTES: ColumnId = ColumnId(1116);
	pub const STORAGE_SNAPSHOTS_LIVE_BYTES: ColumnId = ColumnId(1117);
	pub const STORAGE_SNAPSHOTS_LIVE_COUNT: ColumnId = ColumnId(1118);
	pub const STORAGE_SNAPSHOTS_SUPERSEDED_KEY_BYTES: ColumnId = ColumnId(1119);
	pub const STORAGE_SNAPSHOTS_SUPERSEDED_VALUE_BYTES: ColumnId = ColumnId(1120);
	pub const STORAGE_SNAPSHOTS_SUPERSEDED_BYTES: ColumnId = ColumnId(1121);
	pub const STORAGE_SNAPSHOTS_SUPERSEDED_COUNT: ColumnId = ColumnId(1122);
	pub const STORAGE_SNAPSHOTS_TOTAL_BYTES: ColumnId = ColumnId(1123);
	pub const SOURCE_COMPLETENESS_OBJECT_ID: ColumnId = ColumnId(1132);
	pub const SOURCE_COMPLETENESS_COMPLETE_THROUGH: ColumnId = ColumnId(1133);
	pub const FLOW_STATE_SNAPSHOTS_TS: ColumnId = ColumnId(1134);
	pub const FLOW_STATE_SNAPSHOTS_OPERATOR: ColumnId = ColumnId(1135);
	pub const FLOW_STATE_SNAPSHOTS_KEYSPACE: ColumnId = ColumnId(1137);
	pub const FLOW_STATE_SNAPSHOTS_PHASE: ColumnId = ColumnId(1138);
	pub const FLOW_STATE_SNAPSHOTS_KEYS: ColumnId = ColumnId(1139);
	pub const FLOW_STATE_SNAPSHOTS_KEY_BYTES: ColumnId = ColumnId(1140);
	pub const FLOW_STATE_SNAPSHOTS_VALUE_BYTES: ColumnId = ColumnId(1141);
	pub const FLOW_STATE_SNAPSHOTS_TOTAL_BYTES: ColumnId = ColumnId(1142);
	pub const FLOW_STATE_SNAPSHOTS_NAME: ColumnId = ColumnId(1143);
	pub const FLOW_STATE_SNAPSHOTS_UNMANAGED_BECAUSE: ColumnId = ColumnId(1144);
	pub const FLOW_LATENCY_SNAPSHOTS_TS: ColumnId = ColumnId(1145);
	pub const FLOW_LATENCY_SNAPSHOTS_VIEW: ColumnId = ColumnId(1146);
	pub const FLOW_LATENCY_SNAPSHOTS_NAME: ColumnId = ColumnId(1147);
	pub const FLOW_LATENCY_SNAPSHOTS_N: ColumnId = ColumnId(1148);
	pub const FLOW_LATENCY_SNAPSHOTS_P50: ColumnId = ColumnId(1149);
	pub const FLOW_LATENCY_SNAPSHOTS_P90: ColumnId = ColumnId(1150);
	pub const FLOW_LATENCY_SNAPSHOTS_P100: ColumnId = ColumnId(1152);
	pub const FLOW_LATENCY_SNAPSHOTS_DIGEST: ColumnId = ColumnId(1153);
	pub const FLOW_LATENCY_SNAPSHOTS_HOP_P50: ColumnId = ColumnId(1154);
	pub const FLOW_LATENCY_SNAPSHOTS_HOP_P90: ColumnId = ColumnId(1155);
	pub const FLOW_LATENCY_SNAPSHOTS_HOP_P100: ColumnId = ColumnId(1157);
	pub const FLOW_LATENCY_SNAPSHOTS_HOP_DIGEST: ColumnId = ColumnId(1158);

	pub const RUNTIME_MEMORY_SNAPSHOTS_COLUMNS: [ColumnId; 6] = [
		Self::RUNTIME_MEMORY_SNAPSHOTS_TS,
		Self::RUNTIME_MEMORY_SNAPSHOTS_SCOPE,
		Self::RUNTIME_MEMORY_SNAPSHOTS_METRIC,
		Self::RUNTIME_MEMORY_SNAPSHOTS_VALUE,
		Self::RUNTIME_MEMORY_SNAPSHOTS_UNIT,
		Self::RUNTIME_MEMORY_SNAPSHOTS_KIND,
	];

	pub const RUNTIME_MVCC_SNAPSHOTS_COLUMNS: [ColumnId; 6] = [
		Self::RUNTIME_MVCC_SNAPSHOTS_TS,
		Self::RUNTIME_MVCC_SNAPSHOTS_SCOPE,
		Self::RUNTIME_MVCC_SNAPSHOTS_METRIC,
		Self::RUNTIME_MVCC_SNAPSHOTS_VALUE,
		Self::RUNTIME_MVCC_SNAPSHOTS_UNIT,
		Self::RUNTIME_MVCC_SNAPSHOTS_KIND,
	];

	pub const RUNTIME_OPERATORS_SNAPSHOTS_COLUMNS: [ColumnId; 6] = [
		Self::RUNTIME_OPERATORS_SNAPSHOTS_TS,
		Self::RUNTIME_OPERATORS_SNAPSHOTS_SCOPE,
		Self::RUNTIME_OPERATORS_SNAPSHOTS_METRIC,
		Self::RUNTIME_OPERATORS_SNAPSHOTS_VALUE,
		Self::RUNTIME_OPERATORS_SNAPSHOTS_UNIT,
		Self::RUNTIME_OPERATORS_SNAPSHOTS_KIND,
	];

	pub const INSTRUMENTS_SNAPSHOTS_COLUMNS: [ColumnId; 6] = [
		Self::INSTRUMENTS_SNAPSHOTS_TS,
		Self::INSTRUMENTS_SNAPSHOTS_SCOPE,
		Self::INSTRUMENTS_SNAPSHOTS_METRIC,
		Self::INSTRUMENTS_SNAPSHOTS_VALUE,
		Self::INSTRUMENTS_SNAPSHOTS_UNIT,
		Self::INSTRUMENTS_SNAPSHOTS_KIND,
	];

	pub const PROFILER_SPANS_SNAPSHOTS_COLUMNS: [ColumnId; 16] = [
		Self::PROFILER_SPANS_SNAPSHOTS_TS,
		Self::PROFILER_SPANS_SNAPSHOTS_CATEGORY,
		Self::PROFILER_SPANS_SNAPSHOTS_SPAN_NAME,
		Self::PROFILER_SPANS_SNAPSHOTS_DIM_1,
		Self::PROFILER_SPANS_SNAPSHOTS_DIM_2,
		Self::PROFILER_SPANS_SNAPSHOTS_CALLS,
		Self::PROFILER_SPANS_SNAPSHOTS_TOTAL,
		Self::PROFILER_SPANS_SNAPSHOTS_P50,
		Self::PROFILER_SPANS_SNAPSHOTS_P75,
		Self::PROFILER_SPANS_SNAPSHOTS_P90,
		Self::PROFILER_SPANS_SNAPSHOTS_P95,
		Self::PROFILER_SPANS_SNAPSHOTS_P98,
		Self::PROFILER_SPANS_SNAPSHOTS_P100,
		Self::PROFILER_SPANS_SNAPSHOTS_INPUT_ROWS,
		Self::PROFILER_SPANS_SNAPSHOTS_OUTPUT_ROWS,
		Self::PROFILER_SPANS_SNAPSHOTS_LOCK_WAIT,
	];

	pub const EPOCH_SNAPSHOTS_COLUMNS: [ColumnId; 7] = [
		Self::EPOCH_SNAPSHOTS_TS,
		Self::EPOCH_SNAPSHOTS_SAMPLES,
		Self::EPOCH_SNAPSHOTS_DURABLE_SAMPLES,
		Self::EPOCH_SNAPSHOTS_COVERAGE,
		Self::EPOCH_SNAPSHOTS_GUARANTEED_COVERAGE,
		Self::EPOCH_SNAPSHOTS_PRUNED,
		Self::EPOCH_SNAPSHOTS_UNRESOLVED_LOOKUPS,
	];

	pub const LIFECYCLE_SNAPSHOTS_COLUMNS: [ColumnId; 11] = [
		Self::LIFECYCLE_SNAPSHOTS_TS,
		Self::LIFECYCLE_SNAPSHOTS_CLASS,
		Self::LIFECYCLE_SNAPSHOTS_BINDING,
		Self::LIFECYCLE_SNAPSHOTS_FLOOR_VERSION,
		Self::LIFECYCLE_SNAPSHOTS_BACKLOG_HINT,
		Self::LIFECYCLE_SNAPSHOTS_WORK_DONE,
		Self::LIFECYCLE_SNAPSHOTS_SLICES,
		Self::LIFECYCLE_SNAPSHOTS_STUCK_SLICES,
		Self::LIFECYCLE_SNAPSHOTS_BUDGET_EXHAUSTED_SLICES,
		Self::LIFECYCLE_SNAPSHOTS_GATED_SLICES,
		Self::LIFECYCLE_SNAPSHOTS_ABANDONED_PARTITION_CLEANUPS,
	];

	pub const STORAGE_SNAPSHOTS_COLUMNS: [ColumnId; 14] = [
		Self::STORAGE_SNAPSHOTS_TS,
		Self::STORAGE_SNAPSHOTS_OBJECT_KIND,
		Self::STORAGE_SNAPSHOTS_ID,
		Self::STORAGE_SNAPSHOTS_NAMESPACE_ID,
		Self::STORAGE_SNAPSHOTS_TIER,
		Self::STORAGE_SNAPSHOTS_LIVE_KEY_BYTES,
		Self::STORAGE_SNAPSHOTS_LIVE_VALUE_BYTES,
		Self::STORAGE_SNAPSHOTS_LIVE_BYTES,
		Self::STORAGE_SNAPSHOTS_LIVE_COUNT,
		Self::STORAGE_SNAPSHOTS_SUPERSEDED_KEY_BYTES,
		Self::STORAGE_SNAPSHOTS_SUPERSEDED_VALUE_BYTES,
		Self::STORAGE_SNAPSHOTS_SUPERSEDED_BYTES,
		Self::STORAGE_SNAPSHOTS_SUPERSEDED_COUNT,
		Self::STORAGE_SNAPSHOTS_TOTAL_BYTES,
	];

	pub const SOURCE_COMPLETENESS_COLUMNS: [ColumnId; 2] =
		[Self::SOURCE_COMPLETENESS_OBJECT_ID, Self::SOURCE_COMPLETENESS_COMPLETE_THROUGH];

	pub const FLOW_LATENCY_SNAPSHOTS_COLUMNS: [ColumnId; 12] = [
		Self::FLOW_LATENCY_SNAPSHOTS_TS,
		Self::FLOW_LATENCY_SNAPSHOTS_VIEW,
		Self::FLOW_LATENCY_SNAPSHOTS_NAME,
		Self::FLOW_LATENCY_SNAPSHOTS_N,
		Self::FLOW_LATENCY_SNAPSHOTS_P50,
		Self::FLOW_LATENCY_SNAPSHOTS_P90,
		Self::FLOW_LATENCY_SNAPSHOTS_P100,
		Self::FLOW_LATENCY_SNAPSHOTS_DIGEST,
		Self::FLOW_LATENCY_SNAPSHOTS_HOP_P50,
		Self::FLOW_LATENCY_SNAPSHOTS_HOP_P90,
		Self::FLOW_LATENCY_SNAPSHOTS_HOP_P100,
		Self::FLOW_LATENCY_SNAPSHOTS_HOP_DIGEST,
	];

	pub const FLOW_STATE_SNAPSHOTS_COLUMNS: [ColumnId; 10] = [
		Self::FLOW_STATE_SNAPSHOTS_TS,
		Self::FLOW_STATE_SNAPSHOTS_OPERATOR,
		Self::FLOW_STATE_SNAPSHOTS_NAME,
		Self::FLOW_STATE_SNAPSHOTS_UNMANAGED_BECAUSE,
		Self::FLOW_STATE_SNAPSHOTS_KEYSPACE,
		Self::FLOW_STATE_SNAPSHOTS_PHASE,
		Self::FLOW_STATE_SNAPSHOTS_KEYS,
		Self::FLOW_STATE_SNAPSHOTS_KEY_BYTES,
		Self::FLOW_STATE_SNAPSHOTS_VALUE_BYTES,
		Self::FLOW_STATE_SNAPSHOTS_TOTAL_BYTES,
	];
}

impl Deref for ColumnId {
	type Target = u64;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl PartialEq<u64> for ColumnId {
	fn eq(&self, other: &u64) -> bool {
		self.0.eq(other)
	}
}

impl From<ColumnId> for u64 {
	fn from(value: ColumnId) -> Self {
		value.0
	}
}

impl Serialize for ColumnId {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.serialize_u64(self.0)
	}
}

impl<'de> Deserialize<'de> for ColumnId {
	fn deserialize<D>(deserializer: D) -> Result<ColumnId, D::Error>
	where
		D: Deserializer<'de>,
	{
		struct U64Visitor;

		impl Visitor<'_> for U64Visitor {
			type Value = ColumnId;

			fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
				formatter.write_str("an unsigned 64-bit number")
			}

			fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
				Ok(ColumnId(value))
			}
		}

		deserializer.deserialize_u64(U64Visitor)
	}
}

#[repr(transparent)]
#[derive(Debug, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash)]
pub struct ColumnPropertyId(pub u64);

impl Deref for ColumnPropertyId {
	type Target = u64;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl PartialEq<u64> for ColumnPropertyId {
	fn eq(&self, other: &u64) -> bool {
		self.0.eq(other)
	}
}

impl From<ColumnPropertyId> for u64 {
	fn from(value: ColumnPropertyId) -> Self {
		value.0
	}
}

impl Serialize for ColumnPropertyId {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.serialize_u64(self.0)
	}
}

impl<'de> Deserialize<'de> for ColumnPropertyId {
	fn deserialize<D>(deserializer: D) -> Result<ColumnPropertyId, D::Error>
	where
		D: Deserializer<'de>,
	{
		struct U64Visitor;

		impl Visitor<'_> for U64Visitor {
			type Value = ColumnPropertyId;

			fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
				formatter.write_str("an unsigned 64-bit number")
			}

			fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
				Ok(ColumnPropertyId(value))
			}
		}

		deserializer.deserialize_u64(U64Visitor)
	}
}

#[repr(transparent)]
#[derive(Debug, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash)]
pub struct ColumnBlockId(pub u64);

impl Display for ColumnBlockId {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		Display::fmt(&self.0, f)
	}
}

impl Deref for ColumnBlockId {
	type Target = u64;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl PartialEq<u64> for ColumnBlockId {
	fn eq(&self, other: &u64) -> bool {
		self.0.eq(other)
	}
}

impl From<ColumnBlockId> for u64 {
	fn from(value: ColumnBlockId) -> Self {
		value.0
	}
}

impl From<u64> for ColumnBlockId {
	fn from(value: u64) -> Self {
		Self(value)
	}
}

impl Serialize for ColumnBlockId {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		serializer.serialize_u64(self.0)
	}
}

impl<'de> Deserialize<'de> for ColumnBlockId {
	fn deserialize<D>(deserializer: D) -> Result<ColumnBlockId, D::Error>
	where
		D: Deserializer<'de>,
	{
		struct U64Visitor;

		impl Visitor<'_> for U64Visitor {
			type Value = ColumnBlockId;

			fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
				formatter.write_str("an unsigned 64-bit number")
			}

			fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
				Ok(ColumnBlockId(value))
			}
		}

		deserializer.deserialize_u64(U64Visitor)
	}
}
