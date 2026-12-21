// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod retry_attempts;

use std::sync::LazyLock;

use reifydb_codec::row::{
	pod::EncodedPodRow,
	queue_attempt::EncodedQueueAttemptRow,
	queue_deduplication::EncodedQueueDeduplicationRow,
	shape::{RowFamily, RowShape, RowShapeField, id::RowShapeId},
};
use reifydb_value::value::{
	datetime::DateTime, duration::Duration, partition::Partition, row_number::RowNumber, value_type::ValueType,
};
use retry_attempts::RetryAttempts;
use serde::{Deserialize, Serialize};

use crate::{
	common::TimeSource,
	interface::catalog::{
		column::Column,
		id::{buffer::QueueId, object::NamespaceId},
		partition::PartitionColumn,
	},
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Queue {
	pub id: QueueId,
	pub namespace: NamespaceId,
	pub name: String,
	pub columns: Vec<Column>,
	pub row_shape: RowShapeId,
	pub partition_by: Vec<PartitionColumn>,
	pub dispatch: QueueDispatch,
	pub deduplicate: Option<QueueDeduplicate>,
	pub done: QueueDone,
	pub retry: QueueRetry,
	pub time: TimeSource,
}

impl Queue {
	pub const UNPARTITIONED: Partition = Partition::EMPTY;
	pub const RETRY_BACKOFF_DEFAULT: Duration = Duration::from_seconds_const(10);
	pub const RETRY_BACKOFF_CAP_DEFAULT: Duration = Duration::from_hours_const(1);

	pub fn name(&self) -> &str {
		&self.name
	}

	pub fn ordered_by(&self) -> Option<&str> {
		self.dispatch.ordered_by()
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum QueueDispatch {
	Fifo {
		ordered_by: Option<String>,
	},
}

impl QueueDispatch {
	pub const TAG_FIFO: u8 = 0;

	pub fn tag(&self) -> u8 {
		match self {
			QueueDispatch::Fifo {
				..
			} => Self::TAG_FIFO,
		}
	}

	pub fn ordered_by(&self) -> Option<&str> {
		match self {
			QueueDispatch::Fifo {
				ordered_by,
				..
			} => ordered_by.as_deref(),
		}
	}
}

impl Default for QueueDispatch {
	fn default() -> Self {
		QueueDispatch::Fifo {
			ordered_by: None,
		}
	}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueueDeduplicate {
	pub by: Vec<String>,
	pub ttl: Duration,
}

impl QueueDeduplicate {
	pub fn is_forever(&self) -> bool {
		self.ttl == Duration::MAX
	}
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct QueueDone {
	pub ttl: Option<Duration>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueueRetry {
	pub attempts: u32,
	pub backoff: Duration,
}

impl Default for QueueRetry {
	fn default() -> Self {
		Self {
			attempts: RetryAttempts::DEFAULT.attempts(),
			backoff: Queue::RETRY_BACKOFF_DEFAULT,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueItemStatus {
	Ready = 0,
	Leased = 1,
	Done = 2,
	Dead = 3,
	Parked = 4,
}

impl QueueItemStatus {
	pub fn tag(&self) -> u8 {
		*self as u8
	}
}

impl TryFrom<u8> for QueueItemStatus {
	type Error = u8;

	fn try_from(value: u8) -> Result<Self, Self::Error> {
		match value {
			0 => Ok(QueueItemStatus::Ready),
			1 => Ok(QueueItemStatus::Leased),
			2 => Ok(QueueItemStatus::Done),
			3 => Ok(QueueItemStatus::Dead),
			4 => Ok(QueueItemStatus::Parked),
			other => Err(other),
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueueItemState {
	pub status: QueueItemStatus,
	pub attempt: u32,
	pub budget_base: u32,
	pub key_hash: u64,
	pub not_before: Option<DateTime>,
	pub lease_deadline: Option<DateTime>,
	pub backoff_until: Option<DateTime>,
}

impl QueueItemState {
	pub fn ready(not_before: Option<DateTime>) -> Self {
		Self {
			status: QueueItemStatus::Ready,
			attempt: 0,
			budget_base: 0,
			key_hash: 0,
			not_before,
			lease_deadline: None,
			backoff_until: None,
		}
	}

	pub fn due(&self) -> DateTime {
		let not_before = self.not_before.unwrap_or_else(|| DateTime::from_nanos(0));
		match self.backoff_until {
			Some(backoff_until) if backoff_until > not_before => backoff_until,
			_ => not_before,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueFailure {
	Retry {
		backoff_until: DateTime,
	},
	Dead,
}

pub fn attempts_in_life(attempt: u32, budget_base: u32) -> u32 {
	attempt.saturating_sub(budget_base)
}

pub fn is_exhausted(attempt: u32, budget_base: u32, attempts_max: RetryAttempts) -> bool {
	attempts_in_life(attempt, budget_base) >= attempts_max.attempts()
}

pub fn backoff_delay(base: Duration, cap: Duration, attempts_in_life: u32) -> Duration {
	let exponent = attempts_in_life.saturating_sub(1).min(62);
	base.saturating_mul(1i64 << exponent).min(cap)
}

pub fn on_failure(retry: &QueueRetry, state: &QueueItemState, now: DateTime) -> QueueFailure {
	if is_exhausted(state.attempt, state.budget_base, RetryAttempts::new(retry.attempts)) {
		return QueueFailure::Dead;
	}

	let delay = backoff_delay(
		retry.backoff,
		Queue::RETRY_BACKOFF_CAP_DEFAULT,
		attempts_in_life(state.attempt, state.budget_base),
	);

	QueueFailure::Retry {
		backoff_until: now.add_duration(&delay).unwrap_or(now),
	}
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueuePartitionCounters {
	pub depth: u64,
	pub in_flight: u64,
	pub blocked_keys: u64,
	pub dead: u64,
	pub done: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptOutcome {
	Ok = 0,
	Err = 1,
	Dead = 2,
}

impl AttemptOutcome {
	pub fn tag(&self) -> u8 {
		*self as u8
	}
}

impl TryFrom<u8> for AttemptOutcome {
	type Error = u8;

	fn try_from(value: u8) -> Result<Self, u8> {
		match value {
			0 => Ok(AttemptOutcome::Ok),
			1 => Ok(AttemptOutcome::Err),
			2 => Ok(AttemptOutcome::Dead),
			other => Err(other),
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueueAttemptRecord {
	pub worker: String,
	pub outcome: AttemptOutcome,
	pub response: Option<String>,
	pub finished_at: DateTime,
	pub lost: bool,
	pub anomaly: Option<String>,
}

mod attempt_shape {
	use super::*;

	pub(crate) const WORKER: usize = 0;
	pub(crate) const RESPONSE: usize = 1;
	pub(crate) const ANOMALY: usize = 2;

	pub(crate) static SHAPE: LazyLock<RowShape> = LazyLock::new(|| {
		RowShape::new(
			RowFamily::QueueAttempt,
			vec![
				RowShapeField::of("worker", ValueType::Utf8),
				RowShapeField::of("response", ValueType::Utf8),
				RowShapeField::of("anomaly", ValueType::Utf8),
			],
		)
	});
}

pub fn encode_queue_attempt(record: &QueueAttemptRecord) -> EncodedQueueAttemptRow {
	let shape = &attempt_shape::SHAPE;
	let mut row = shape.allocate_queue_attempt();
	row.set_outcome(record.outcome.tag());
	row.set_lost(record.lost);
	row.set_finished_at(record.finished_at);
	shape.set_utf8(&mut row, attempt_shape::WORKER, &record.worker);
	if let Some(response) = &record.response {
		shape.set_utf8(&mut row, attempt_shape::RESPONSE, response);
	}
	if let Some(anomaly) = &record.anomaly {
		shape.set_utf8(&mut row, attempt_shape::ANOMALY, anomaly);
	}
	row.freeze()
}

pub fn decode_queue_attempt(row: &EncodedQueueAttemptRow) -> Option<QueueAttemptRecord> {
	let shape = &attempt_shape::SHAPE;
	let outcome = row.outcome().try_into().ok()?;
	let lost = row.lost();
	let finished_at = row.finished_at();
	let bytes = row.as_slice();
	Some(QueueAttemptRecord {
		worker: shape.get_utf8(bytes, attempt_shape::WORKER).to_string(),
		outcome,
		response: shape.try_get_utf8(bytes, attempt_shape::RESPONSE).map(str::to_string),
		finished_at,
		lost,
		anomaly: shape.try_get_utf8(bytes, attempt_shape::ANOMALY).map(str::to_string),
	})
}

mod deduplication_shape {
	use super::*;

	pub(crate) static SHAPE: LazyLock<RowShape> =
		LazyLock::new(|| RowShape::new(RowFamily::QueueDeduplication, vec![]));
}

pub fn encode_queue_deduplication(row_number: RowNumber, expires_at: DateTime) -> EncodedQueueDeduplicationRow {
	let mut row = deduplication_shape::SHAPE.allocate_queue_deduplication();
	row.set_row_number(row_number);
	row.set_expires_at(expires_at);
	row.freeze()
}

pub fn decode_queue_deduplication(row: &EncodedQueueDeduplicationRow) -> Option<(RowNumber, DateTime)> {
	if row.as_slice().len() < deduplication_shape::SHAPE.header_size() {
		return None;
	}
	Some((row.row_number(), row.expires_at()))
}

mod item_state_shape {
	use super::*;

	pub(crate) const STATUS: usize = 0;
	pub(crate) const ATTEMPT: usize = 1;
	pub(crate) const BUDGET_BASE: usize = 2;
	pub(crate) const KEY_HASH: usize = 3;
	pub(crate) const NOT_BEFORE: usize = 4;
	pub(crate) const LEASE_DEADLINE: usize = 5;
	pub(crate) const BACKOFF_UNTIL: usize = 6;

	pub(crate) static SHAPE: LazyLock<RowShape> = LazyLock::new(|| {
		RowShape::new(
			RowFamily::Pod,
			vec![
				RowShapeField::of("status", ValueType::Uint8),
				RowShapeField::of("attempt", ValueType::Uint32),
				RowShapeField::of("budget_base", ValueType::Uint32),
				RowShapeField::of("key_hash", ValueType::Uint64),
				RowShapeField::of("not_before", ValueType::DateTime),
				RowShapeField::of("lease_deadline", ValueType::DateTime),
				RowShapeField::of("backoff_until", ValueType::DateTime),
			],
		)
	});
}

mod partition_counters_shape {
	use super::*;

	pub(crate) const DEPTH: usize = 0;
	pub(crate) const IN_FLIGHT: usize = 1;
	pub(crate) const BLOCKED_KEYS: usize = 2;
	pub(crate) const DEAD: usize = 3;
	pub(crate) const DONE: usize = 4;

	pub(crate) static SHAPE: LazyLock<RowShape> = LazyLock::new(|| {
		RowShape::new(
			RowFamily::Pod,
			vec![
				RowShapeField::of("depth", ValueType::Uint64),
				RowShapeField::of("in_flight", ValueType::Uint64),
				RowShapeField::of("blocked_keys", ValueType::Uint64),
				RowShapeField::of("dead", ValueType::Uint64),
				RowShapeField::of("done", ValueType::Uint64),
			],
		)
	});
}

pub fn encode_queue_item_state(state: &QueueItemState) -> EncodedPodRow {
	let shape = &item_state_shape::SHAPE;
	let mut row = shape.allocate_pod();
	shape.set::<u8>(&mut row, item_state_shape::STATUS, state.status.tag());
	shape.set::<u32>(&mut row, item_state_shape::ATTEMPT, state.attempt);
	shape.set::<u32>(&mut row, item_state_shape::BUDGET_BASE, state.budget_base);
	shape.set::<u64>(&mut row, item_state_shape::KEY_HASH, state.key_hash);
	if let Some(not_before) = state.not_before {
		shape.set::<DateTime>(&mut row, item_state_shape::NOT_BEFORE, not_before);
	}
	if let Some(lease_deadline) = state.lease_deadline {
		shape.set::<DateTime>(&mut row, item_state_shape::LEASE_DEADLINE, lease_deadline);
	}
	if let Some(backoff_until) = state.backoff_until {
		shape.set::<DateTime>(&mut row, item_state_shape::BACKOFF_UNTIL, backoff_until);
	}
	row.freeze()
}

pub fn decode_queue_item_state(row: &EncodedPodRow) -> Option<QueueItemState> {
	let shape = &item_state_shape::SHAPE;
	let row = row.as_slice();
	Some(QueueItemState {
		status: shape.get::<u8>(row, item_state_shape::STATUS).try_into().ok()?,
		attempt: shape.get::<u32>(row, item_state_shape::ATTEMPT),
		budget_base: shape.get::<u32>(row, item_state_shape::BUDGET_BASE),
		key_hash: shape.get::<u64>(row, item_state_shape::KEY_HASH),
		not_before: shape.try_get::<DateTime>(row, item_state_shape::NOT_BEFORE),
		lease_deadline: shape.try_get::<DateTime>(row, item_state_shape::LEASE_DEADLINE),
		backoff_until: shape.try_get::<DateTime>(row, item_state_shape::BACKOFF_UNTIL),
	})
}

pub fn encode_queue_partition_counters(counters: &QueuePartitionCounters) -> EncodedPodRow {
	let shape = &partition_counters_shape::SHAPE;
	let mut row = shape.allocate_pod();
	shape.set::<u64>(&mut row, partition_counters_shape::DEPTH, counters.depth);
	shape.set::<u64>(&mut row, partition_counters_shape::IN_FLIGHT, counters.in_flight);
	shape.set::<u64>(&mut row, partition_counters_shape::BLOCKED_KEYS, counters.blocked_keys);
	shape.set::<u64>(&mut row, partition_counters_shape::DEAD, counters.dead);
	shape.set::<u64>(&mut row, partition_counters_shape::DONE, counters.done);
	row.freeze()
}

pub fn decode_queue_partition_counters(row: &EncodedPodRow) -> QueuePartitionCounters {
	let shape = &partition_counters_shape::SHAPE;
	let row = row.as_slice();
	QueuePartitionCounters {
		depth: shape.get::<u64>(row, partition_counters_shape::DEPTH),
		in_flight: shape.get::<u64>(row, partition_counters_shape::IN_FLIGHT),
		blocked_keys: shape.get::<u64>(row, partition_counters_shape::BLOCKED_KEYS),
		dead: shape.get::<u64>(row, partition_counters_shape::DEAD),
		done: shape.get::<u64>(row, partition_counters_shape::DONE),
	}
}

#[cfg(test)]
mod tests;
