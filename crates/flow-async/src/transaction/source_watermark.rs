// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_model::{
	common::TimeDomain,
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
};
use reifydb_value::{error::ValueError, reifydb_assertions, value::datetime::DateTime};
use tracing::{info, warn};

use crate::transaction::{
	FlowTransaction,
	state::{StateExtension, decode_payload, encode_payload},
};

pub const UNSEEN: DateTime = DateTime::MIN;

const IMPLAUSIBLE_JUMP_MS: i64 = 3_600_000;

pub fn source_watermark_key() -> GroupStateKey {
	OperatorStateKey::inner_encoded(GroupId::ROOT, KeyspaceId::SOURCE_WATERMARK, vec![])
}

pub struct SourceWatermarks;

impl SourceWatermarks {
	pub fn advance(source: OperatorId, txn: &mut impl FlowTransaction, at: DateTime) -> Result<(), ValueError> {
		let coordinate = at.to_millis();
		let previous = raw(source, txn)?;
		if coordinate <= previous {
			return Ok(());
		}
		if previous > UNSEEN.to_millis() && coordinate > previous.saturating_add(IMPLAUSIBLE_JUMP_MS) {
			warn!(
				source = source.0,
				from_ms = previous,
				to_ms = coordinate,
				delta_ms = coordinate - previous,
				"source watermark jumped by more than an hour in one step; a row stamped from a \
				 clock rather than from its own event time moves the watermark to now and can seal \
				 every open window at once"
			);
		}
		Self::persist(source, txn, coordinate)
	}

	pub fn persist(source: OperatorId, txn: &mut impl FlowTransaction, coordinate: i64) -> Result<(), ValueError> {
		txn.state_set(source, vec![(source_watermark_key(), encode_payload(&coordinate)?)])?;
		txn.source_watermark_cache().insert(source, coordinate);
		Ok(())
	}

	pub fn source_watermark(source: OperatorId, txn: &mut impl FlowTransaction) -> Result<DateTime, ValueError> {
		Ok(DateTime::from_millis(raw(source, txn)?))
	}

	pub fn flow_watermark(
		sources: &[(OperatorId, TimeDomain)],
		txn: &mut impl FlowTransaction,
	) -> Result<DateTime, ValueError> {
		reifydb_assertions! {
			assert!(
				!sources.is_empty(),
				"a flow watermark was read with no sources; the merge over nothing would \
				 pin the watermark at zero and hold every window open, so the caller failed \
				 to wire the flow's source list"
			);
		}
		let mut processing: Option<i64> = None;
		let mut event: Option<i64> = None;
		let mut per_source: Vec<(OperatorId, TimeDomain, i64)> = Vec::with_capacity(sources.len());
		for (source, domain) in sources {
			let value = raw(*source, txn)?;
			per_source.push((*source, *domain, value));
			match domain {
				TimeDomain::Processing => {
					processing = Some(processing.map_or(value, |current| current.max(value)))
				}
				TimeDomain::Event => event = Some(event.map_or(value, |current| current.min(value))),
			}
		}
		let merged = match (processing, event) {
			(Some(processing), Some(event)) => processing.min(event),
			(Some(only), None) | (None, Some(only)) => only,
			(None, None) => UNSEEN.to_millis(),
		};
		if merged <= UNSEEN.to_millis() && per_source.iter().any(|(_, _, value)| *value > UNSEEN.to_millis()) {
			let pinning: Vec<u64> = per_source
				.iter()
				.filter(|(_, domain, value)| {
					*value <= UNSEEN.to_millis()
						&& (*domain == TimeDomain::Event
							|| processing == Some(UNSEEN.to_millis()))
				})
				.map(|(source, _, _)| source.0)
				.collect();
			info!(
				sources = sources.len(),
				pinned_by = ?pinning,
				"flow watermark merged to the epoch while other sources have advanced; event sources take \
				 the min and processing sources the max, so the listed sources hold every window open until \
				 they report"
			);
		}
		Ok(DateTime::from_millis(merged))
	}
}

fn raw(source: OperatorId, txn: &mut impl FlowTransaction) -> Result<i64, ValueError> {
	if let Some(cached) = txn.source_watermark_cache().get(&source).copied() {
		return Ok(cached);
	}
	let key = source_watermark_key();
	let stored = txn.state_get(source, from_ref(&key))?.pop().flatten();
	txn.state_classify(source, &key, stored.is_some());
	let value = match stored {
		Some(row) => decode_payload::<i64>(&row)?,
		None => UNSEEN.to_millis(),
	};
	txn.source_watermark_cache().insert(source, value);
	Ok(value)
}
