// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_macro::operator_state;
use reifydb_model::{
	common::TimeDomain,
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{datetime::DateTime, duration::Duration},
};
use tracing::info;

use crate::transaction::{
	FlowTransaction,
	state::{StateExtension, decode_payload, encode_payload},
};

pub const UNSEEN: DateTime = DateTime::MIN;

#[operator_state]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reach {
	pub watermark: DateTime,
	pub waiting: Option<DateTime>,
}

impl Reach {
	pub const NONE: Self = Self {
		watermark: UNSEEN,
		waiting: None,
	};
}

pub fn reach(from: Reach, times: &[DateTime], ahead_max: Duration) -> Reach {
	let (Some(first), Some(last)) = (times.iter().copied().min(), times.iter().copied().max()) else {
		return from;
	};
	if from.watermark <= UNSEEN {
		return Reach {
			watermark: last,
			waiting: None,
		};
	}
	if let Some(newest) = newest_within(times, from.watermark.saturating_add(ahead_max)) {
		return Reach {
			watermark: from.watermark.max(newest),
			waiting: None,
		};
	}
	match from.waiting {
		Some(waiting) if waiting <= last => {
			let limit = waiting.saturating_add(ahead_max);
			Reach {
				watermark: newest_within(times, limit).map_or(waiting, |at| at.max(waiting)),
				waiting: times.iter().copied().filter(|at| *at > limit).min(),
			}
		}
		_ => Reach {
			watermark: from.watermark,
			waiting: Some(first),
		},
	}
}

fn newest_within(times: &[DateTime], limit: DateTime) -> Option<DateTime> {
	times.iter().copied().filter(|at| *at <= limit).max()
}

pub fn source_watermark_key() -> GroupStateKey {
	OperatorStateKey::inner_encoded(GroupId::ROOT, KeyspaceId::SOURCE_WATERMARK, vec![])
}

pub struct SourceWatermarks;

impl SourceWatermarks {
	pub fn advance(source: OperatorId, txn: &mut impl FlowTransaction, at: DateTime) -> Result<(), ValueError> {
		let previous = raw(source, txn)?;
		if at.to_millis() <= previous.watermark.to_millis() {
			return Ok(());
		}
		Self::persist(
			source,
			txn,
			Reach {
				watermark: at,
				..previous
			},
		)
	}

	pub fn observe(
		source: OperatorId,
		txn: &mut impl FlowTransaction,
		times: &[DateTime],
		ahead_max: Duration,
	) -> Result<Option<DateTime>, ValueError> {
		let from = raw(source, txn)?;
		let next = reach(from, times, ahead_max);
		if next.waiting != from.waiting {
			Self::persist(
				source,
				txn,
				Reach {
					watermark: from.watermark,
					waiting: next.waiting,
				},
			)?;
		}
		Ok((next.watermark > from.watermark).then_some(next.watermark))
	}

	pub fn persist(source: OperatorId, txn: &mut impl FlowTransaction, reach: Reach) -> Result<(), ValueError> {
		txn.state_set(source, vec![(source_watermark_key(), encode_payload(&reach)?)])?;
		txn.source_watermark_cache().insert(source, reach);
		Ok(())
	}

	pub fn source_watermark(source: OperatorId, txn: &mut impl FlowTransaction) -> Result<DateTime, ValueError> {
		Ok(DateTime::from_millis(raw(source, txn)?.watermark.to_millis()))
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
			let value = raw(*source, txn)?.watermark.to_millis();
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

fn raw(source: OperatorId, txn: &mut impl FlowTransaction) -> Result<Reach, ValueError> {
	if let Some(cached) = txn.source_watermark_cache().get(&source).copied() {
		return Ok(cached);
	}
	let key = source_watermark_key();
	let stored = txn.state_get(source, from_ref(&key))?.pop().flatten();
	txn.state_classify(source, &key, stored.is_some());
	let value = match stored {
		Some(row) => decode_payload::<Reach>(&row)?,
		None => Reach::NONE,
	};
	txn.source_watermark_cache().insert(source, value);
	Ok(value)
}
