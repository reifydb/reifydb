// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;

use reifydb_core::{
	interface::store::EntryKind,
	key::{
		any::TaggedKey,
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
		series::{StorageSeriesKey, partitioned::StoragePartitionedSeriesKey},
	},
};
use reifydb_store::tier::point::PointDomain;

use crate::tier::point::{
	MultiPointDomain, MultiPointRow, PartitionedRowPointDomain, PartitionedSeriesPointDomain, RowPointDomain,
	SeriesPointDomain,
};

impl PointDomain for MultiPointDomain {
	type Dimension = EntryKind;
	type Key = TaggedKey;
	type MetricBucket = ();
	type Row = MultiPointRow;

	const METRIC_BUCKETS: usize = 1;

	const SCOPE: &'static str = "multi_point";

	fn metric_bucket(_key: &Self::Key) -> Option<usize> {
		Some(0)
	}

	fn supersede(resident: &mut Self::Row, incoming: Self::Row) -> bool {
		supersede_versioned(resident, incoming)
	}

	fn metric_bucket_at(_index: usize) -> Self::MetricBucket {}

	fn metric_bucket_name(_slot: Self::MetricBucket) -> Cow<'static, str> {
		Cow::Borrowed("row")
	}
}

fn supersede_versioned(resident: &mut MultiPointRow, incoming: MultiPointRow) -> bool {
	if resident.version > incoming.version {
		return false;
	}
	resident.previous = if resident.version < incoming.version {
		Some(Box::new((resident.version, resident.value.take())))
	} else {
		None
	};
	resident.version = incoming.version;
	resident.value = incoming.value;
	true
}

impl PointDomain for RowPointDomain {
	type Dimension = EntryKind;
	type Key = StorageRowKey;
	type MetricBucket = ();
	type Row = MultiPointRow;

	const METRIC_BUCKETS: usize = 1;

	const SCOPE: &'static str = "multi_point_row";

	fn metric_bucket(_key: &StorageRowKey) -> Option<usize> {
		Some(0)
	}

	fn supersede(resident: &mut Self::Row, incoming: Self::Row) -> bool {
		supersede_versioned(resident, incoming)
	}

	fn metric_bucket_at(_index: usize) -> Self::MetricBucket {}

	fn metric_bucket_name(_slot: Self::MetricBucket) -> Cow<'static, str> {
		Cow::Borrowed("row")
	}
}

impl PointDomain for PartitionedRowPointDomain {
	type Dimension = EntryKind;
	type Key = StoragePartitionedRowKey;
	type MetricBucket = ();
	type Row = MultiPointRow;

	const METRIC_BUCKETS: usize = 1;

	const SCOPE: &'static str = "multi_point_partitioned_row";

	fn metric_bucket(_key: &StoragePartitionedRowKey) -> Option<usize> {
		Some(0)
	}

	fn supersede(resident: &mut Self::Row, incoming: Self::Row) -> bool {
		supersede_versioned(resident, incoming)
	}

	fn metric_bucket_at(_index: usize) -> Self::MetricBucket {}

	fn metric_bucket_name(_slot: Self::MetricBucket) -> Cow<'static, str> {
		Cow::Borrowed("row")
	}
}

impl PointDomain for SeriesPointDomain {
	type Dimension = EntryKind;
	type Key = StorageSeriesKey;
	type MetricBucket = ();
	type Row = MultiPointRow;

	const METRIC_BUCKETS: usize = 1;

	const SCOPE: &'static str = "multi_point_series";

	fn metric_bucket(_key: &StorageSeriesKey) -> Option<usize> {
		Some(0)
	}

	fn supersede(resident: &mut Self::Row, incoming: Self::Row) -> bool {
		supersede_versioned(resident, incoming)
	}

	fn metric_bucket_at(_index: usize) -> Self::MetricBucket {}

	fn metric_bucket_name(_slot: Self::MetricBucket) -> Cow<'static, str> {
		Cow::Borrowed("row")
	}
}

impl PointDomain for PartitionedSeriesPointDomain {
	type Dimension = EntryKind;
	type Key = StoragePartitionedSeriesKey;
	type MetricBucket = ();
	type Row = MultiPointRow;

	const METRIC_BUCKETS: usize = 1;

	const SCOPE: &'static str = "multi_point_partitioned_series";

	fn metric_bucket(_key: &StoragePartitionedSeriesKey) -> Option<usize> {
		Some(0)
	}

	fn supersede(resident: &mut Self::Row, incoming: Self::Row) -> bool {
		supersede_versioned(resident, incoming)
	}

	fn metric_bucket_at(_index: usize) -> Self::MetricBucket {}

	fn metric_bucket_name(_slot: Self::MetricBucket) -> Cow<'static, str> {
		Cow::Borrowed("row")
	}
}
