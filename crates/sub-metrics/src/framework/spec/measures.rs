// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{interface::catalog::id::object::NamespaceId, metrics::sample::MetricKind};
use reifydb_value::value::value_type::ValueType;

use crate::framework::spec::{DimensionSpec, DomainShape, DomainSpec, MeasureSpec, MetricsDomain};

pub(crate) fn dim(name: &'static str, data_type: ValueType) -> DimensionSpec {
	DimensionSpec {
		name,
		data_type,
		optional: false,
	}
}

pub(crate) fn dim_optional(name: &'static str, data_type: ValueType) -> DimensionSpec {
	DimensionSpec {
		name,
		data_type,
		optional: true,
	}
}

pub(crate) fn level(name: &'static str, data_type: ValueType) -> MeasureSpec {
	MeasureSpec {
		name,
		data_type,
		kind: MetricKind::Level,
		optional: false,
	}
}

pub(crate) fn counter(name: &'static str, data_type: ValueType) -> MeasureSpec {
	MeasureSpec {
		name,
		data_type,
		kind: MetricKind::Counter,
		optional: false,
	}
}

pub(crate) fn level_optional(name: &'static str, data_type: ValueType) -> MeasureSpec {
	MeasureSpec {
		name,
		data_type,
		kind: MetricKind::Level,
		optional: true,
	}
}

pub(crate) fn cumulative(name: &'static str, data_type: ValueType) -> MeasureSpec {
	MeasureSpec {
		name,
		data_type,
		kind: MetricKind::Cumulative,
		optional: false,
	}
}

pub(crate) fn cumulative_optional(name: &'static str, data_type: ValueType) -> MeasureSpec {
	MeasureSpec {
		name,
		data_type,
		kind: MetricKind::Cumulative,
		optional: true,
	}
}

pub(crate) fn distribution(name: &'static str, data_type: ValueType) -> MeasureSpec {
	MeasureSpec {
		name,
		data_type,
		kind: MetricKind::Distribution,
		optional: false,
	}
}

pub(crate) fn long_spec(domain: MetricsDomain, namespace: NamespaceId, has_total: bool) -> DomainSpec {
	DomainSpec {
		domain,
		namespace,
		shape: DomainShape::Long,
		dimensions: Vec::new(),
		measures: Vec::new(),
		has_total,
	}
}
