// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::id::buffer::QueueId;
use reifydb_routine_abi::error::QueueError;
use reifydb_value::{
	fragment::Fragment,
	value::{partition::Partition, row_number::RowNumber},
};

const PREFIX: &str = "qt1";
const FIELDS: usize = 6;

#[derive(Debug, Clone, PartialEq)]
pub struct ClaimToken {
	pub queue: QueueId,
	pub partition: Partition,
	pub row: RowNumber,
	pub attempt: u32,
	pub worker: String,
}

impl ClaimToken {
	pub fn format(&self) -> String {
		format!(
			"{}:{}:{}:{}:{}:{}",
			PREFIX, self.queue.0, self.partition.0, self.row.0, self.attempt, self.worker
		)
	}

	pub fn parse(procedure: &'static str, fragment: &Fragment, token: &str) -> Result<Self, QueueError> {
		Self::split(token).ok_or_else(|| QueueError::TokenInvalid {
			procedure,
			fragment: fragment.clone(),
			token: token.to_string(),
		})
	}

	fn split(token: &str) -> Option<Self> {
		let mut parts = token.splitn(FIELDS, ':');

		if parts.next()? != PREFIX {
			return None;
		}

		let queue = parts.next()?.parse::<u64>().ok()?;
		let partition = Partition(parts.next()?.parse::<u128>().ok()?);
		let row = parts.next()?.parse::<u64>().ok()?;
		let attempt = parts.next()?.parse::<u32>().ok()?;
		let worker = parts.next()?;

		if worker.is_empty() {
			return None;
		}

		Some(Self {
			queue: QueueId(queue),
			partition,
			row: RowNumber(row),
			attempt,
			worker: worker.to_string(),
		})
	}
}

#[cfg(test)]
mod tests;
