// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::vtable::user::UserVTableColumn;
use reifydb_core::{interface::catalog::id::object::NamespaceId, metrics::sample::MetricKind};
use reifydb_value::value::value_type::{ValueType, type_spec::TypeSpec};

mod domain_spec;
mod measures;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MetricsDomain {
	RuntimeMemory,
	RuntimeMvcc,
	RuntimeOperators,
	ProcProcessIo,
	ProcProcessMemory,
	ProcProcessSched,
	ProcCgroupIo,
	ProcCgroupMemory,
	ProcCgroupCpu,
	ProcCgroupPressure,
	StoreMultiCommit,
	StoreMultiRange,
	StoreMultiPoint,
	StoreMultiPersistent,
	StoreSingleCommit,
	StoreSinglePersistent,
	StoreOperatorRangeKeyspace,
	StoreOperatorPersistent,
	Instruments,
	Epoch,
	Lifecycle,
	Storage,
	ProfilerSpans,
	FlowState,
	FlowLatency,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Surface {
	Current,
	Total,
}

impl Surface {
	pub fn table_name(&self) -> &'static str {
		match self {
			Surface::Current => "current",
			Surface::Total => "total",
		}
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DomainShape {
	Long,
	Wide,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PushKind {
	Census,
	Update,
}

#[derive(Clone, Debug)]
pub struct DimensionSpec {
	pub name: &'static str,
	pub data_type: ValueType,
	pub optional: bool,
}

impl DimensionSpec {
	pub fn buffer_type(&self) -> TypeSpec {
		TypeSpec {
			value_type: self.data_type.clone(),
			optional: self.optional,
		}
	}
}

#[derive(Clone, Debug)]
pub struct MeasureSpec {
	pub name: &'static str,
	pub data_type: ValueType,
	pub kind: MetricKind,
	pub optional: bool,
}

impl MeasureSpec {
	pub fn buffer_type(&self) -> TypeSpec {
		TypeSpec {
			value_type: self.data_type.clone(),
			optional: self.optional,
		}
	}
}

#[derive(Clone, Debug)]
pub struct DomainSpec {
	pub domain: MetricsDomain,
	pub namespace: NamespaceId,
	pub shape: DomainShape,
	pub dimensions: Vec<DimensionSpec>,
	pub measures: Vec<MeasureSpec>,
	pub has_total: bool,
}

impl DomainSpec {
	pub fn columns(&self, surface: Surface) -> Vec<UserVTableColumn> {
		match self.shape {
			DomainShape::Long => long_columns(),
			DomainShape::Wide => self.wide_columns(surface),
		}
	}

	pub fn surface_measures(&self, surface: Surface) -> Vec<&MeasureSpec> {
		self.measures
			.iter()
			.filter(|m| {
				surface == Surface::Current
					|| !matches!(m.kind, MetricKind::Level | MetricKind::Cumulative)
			})
			.collect()
	}

	fn wide_columns(&self, surface: Surface) -> Vec<UserVTableColumn> {
		let mut columns =
			vec![UserVTableColumn::new("ts", TypeSpec::bare(ValueType::DateTime), MetricKind::Dimension)];
		for dimension in &self.dimensions {
			columns.push(UserVTableColumn::new(
				dimension.name,
				dimension.buffer_type(),
				MetricKind::Dimension,
			));
		}
		for measure in self.surface_measures(surface) {
			let column_kind = if surface == Surface::Current && measure.kind == MetricKind::Counter {
				MetricKind::Delta
			} else {
				measure.kind
			};
			columns.push(UserVTableColumn::new(measure.name, measure.buffer_type(), column_kind));
		}
		columns
	}
}

fn long_columns() -> Vec<UserVTableColumn> {
	vec![
		UserVTableColumn::new("ts", TypeSpec::bare(ValueType::DateTime), MetricKind::Dimension),
		UserVTableColumn::new("scope", TypeSpec::bare(ValueType::Utf8), MetricKind::Dimension),
		UserVTableColumn::new("metric", TypeSpec::bare(ValueType::Utf8), MetricKind::Dimension),
		UserVTableColumn::new("value", TypeSpec::bare(ValueType::Float64), MetricKind::Level),
		UserVTableColumn::new("unit", TypeSpec::bare(ValueType::Utf8), MetricKind::Dimension),
		UserVTableColumn::new("kind", TypeSpec::bare(ValueType::Utf8), MetricKind::Dimension),
	]
}

impl MetricsDomain {
	pub const ALL: [MetricsDomain; 25] = [
		MetricsDomain::RuntimeMemory,
		MetricsDomain::RuntimeMvcc,
		MetricsDomain::RuntimeOperators,
		MetricsDomain::ProcProcessIo,
		MetricsDomain::ProcProcessMemory,
		MetricsDomain::ProcProcessSched,
		MetricsDomain::ProcCgroupIo,
		MetricsDomain::ProcCgroupMemory,
		MetricsDomain::ProcCgroupCpu,
		MetricsDomain::ProcCgroupPressure,
		MetricsDomain::StoreMultiCommit,
		MetricsDomain::StoreMultiRange,
		MetricsDomain::StoreMultiPoint,
		MetricsDomain::StoreMultiPersistent,
		MetricsDomain::StoreSingleCommit,
		MetricsDomain::StoreSinglePersistent,
		MetricsDomain::StoreOperatorRangeKeyspace,
		MetricsDomain::StoreOperatorPersistent,
		MetricsDomain::Instruments,
		MetricsDomain::Epoch,
		MetricsDomain::Lifecycle,
		MetricsDomain::Storage,
		MetricsDomain::ProfilerSpans,
		MetricsDomain::FlowState,
		MetricsDomain::FlowLatency,
	];

	pub fn push_kind(self) -> PushKind {
		match self {
			MetricsDomain::Storage
			| MetricsDomain::FlowState
			| MetricsDomain::FlowLatency
			| MetricsDomain::ProcProcessIo
			| MetricsDomain::ProcProcessMemory
			| MetricsDomain::ProcProcessSched
			| MetricsDomain::ProcCgroupIo
			| MetricsDomain::ProcCgroupMemory
			| MetricsDomain::ProcCgroupCpu
			| MetricsDomain::ProcCgroupPressure => PushKind::Census,
			MetricsDomain::RuntimeMemory
			| MetricsDomain::RuntimeMvcc
			| MetricsDomain::RuntimeOperators
			| MetricsDomain::StoreMultiCommit
			| MetricsDomain::StoreMultiRange
			| MetricsDomain::StoreMultiPoint
			| MetricsDomain::StoreMultiPersistent
			| MetricsDomain::StoreSingleCommit
			| MetricsDomain::StoreSinglePersistent
			| MetricsDomain::StoreOperatorRangeKeyspace
			| MetricsDomain::StoreOperatorPersistent
			| MetricsDomain::Instruments
			| MetricsDomain::Epoch
			| MetricsDomain::Lifecycle
			| MetricsDomain::ProfilerSpans => PushKind::Update,
		}
	}

	pub fn snapshots_path(self) -> Option<&'static str> {
		match self {
			MetricsDomain::RuntimeMemory => Some("system::metric::runtime::memory::snapshots"),
			MetricsDomain::RuntimeMvcc => Some("system::metric::runtime::mvcc::snapshots"),
			MetricsDomain::RuntimeOperators => Some("system::metric::runtime::operator::snapshots"),
			MetricsDomain::Instruments => Some("system::metric::instrument::snapshots"),
			MetricsDomain::Epoch => Some("system::metric::epoch::snapshots"),
			MetricsDomain::Lifecycle => Some("system::metric::lifecycle::snapshots"),
			MetricsDomain::Storage => Some("system::metric::store::snapshots"),
			MetricsDomain::ProfilerSpans => Some("system::metric::profiler::span::snapshots"),
			MetricsDomain::FlowState => Some("system::metric::flow::state::snapshots"),
			MetricsDomain::FlowLatency => Some("system::metric::flow::latency::snapshots"),
			MetricsDomain::ProcProcessIo
			| MetricsDomain::ProcProcessMemory
			| MetricsDomain::ProcProcessSched
			| MetricsDomain::ProcCgroupIo
			| MetricsDomain::ProcCgroupMemory
			| MetricsDomain::ProcCgroupCpu
			| MetricsDomain::ProcCgroupPressure
			| MetricsDomain::StoreMultiCommit
			| MetricsDomain::StoreMultiRange
			| MetricsDomain::StoreMultiPoint
			| MetricsDomain::StoreMultiPersistent
			| MetricsDomain::StoreSingleCommit
			| MetricsDomain::StoreSinglePersistent
			| MetricsDomain::StoreOperatorRangeKeyspace
			| MetricsDomain::StoreOperatorPersistent => None,
		}
	}

	pub fn snapshot_every_tick(self) -> bool {
		self == MetricsDomain::FlowLatency
	}
}

#[cfg(test)]
mod tests;
