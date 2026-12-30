// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::{EncodedCatalogRow, EncodedCatalogRowBuilder};
use reifydb_macro::catalog_shape;
use reifydb_model::interface::catalog::{
	partition::{self, PartitionColumn},
	queue::{QueueDeduplicate, QueueDispatch},
};
use reifydb_value::{error::ValueError, value::duration::Duration};

catalog_shape! {
	pub(crate) queue {
		id: u64,
		namespace: u64,
		name: utf8,
		partition_by: utf8,
		ordered_by: utf8,
		done_ttl: Duration?,
		retry_attempts: u32,
		retry_backoff: Duration,
		deduplicate_by: utf8,
		deduplicate_ttl: Duration,
		dispatch: u8,
		ts: utf8,
		time_domain: u8,
		row_shape: u32,
	}

	pub(crate) queue_namespace {
		id: u64,
		name: utf8,
	}
}

pub(crate) fn decode_dispatch(bytes: &EncodedCatalogRow) -> QueueDispatch {
	let ordered_by = match queue::get_ordered_by(bytes) {
		"" => None,
		column => Some(column.to_string()),
	};
	QueueDispatch::Fifo {
		ordered_by,
	}
}

pub(crate) fn encode_dispatch(row: &mut EncodedCatalogRowBuilder, dispatch: &QueueDispatch) {
	queue::set_dispatch(row, dispatch.tag());
	queue::set_ordered_by(row, dispatch.ordered_by().unwrap_or(""));
}

pub(crate) fn decode_partition_by(bytes: &EncodedCatalogRow) -> Result<Vec<PartitionColumn>, ValueError> {
	partition::decode_partition_by(queue::get_partition_by(bytes))
}

pub(crate) fn decode_deduplicate(bytes: &EncodedCatalogRow) -> Option<QueueDeduplicate> {
	let by = queue::get_deduplicate_by(bytes);
	if by.is_empty() {
		return None;
	}
	Some(QueueDeduplicate {
		by: by.split(',').map(|column| column.to_string()).collect(),
		ttl: queue::get_deduplicate_ttl(bytes),
	})
}

pub(crate) fn encode_deduplicate(row: &mut EncodedCatalogRowBuilder, deduplicate: Option<&QueueDeduplicate>) {
	match deduplicate {
		Some(deduplicate) => {
			queue::set_deduplicate_by(row, deduplicate.by.join(","));
			queue::set_deduplicate_ttl(row, deduplicate.ttl);
		}
		None => {
			queue::set_deduplicate_by(row, "");
			queue::set_deduplicate_ttl(row, Duration::zero());
		}
	}
}
