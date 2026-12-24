// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::id::buffer::QueueId;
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
			PREFIX,
			self.queue.0,
			encode_hex(self.partition.as_bytes()),
			self.row.0,
			self.attempt,
			self.worker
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
		let partition = Partition::from_encoded(&decode_hex(parts.next()?)?);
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

fn encode_hex(bytes: &[u8]) -> String {
	bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn decode_hex(text: &str) -> Option<Vec<u8>> {
	if text.len() % 2 != 0 || !text.is_ascii() {
		return None;
	}
	(0..text.len()).step_by(2).map(|at| u8::from_str_radix(&text[at..at + 2], 16).ok()).collect()
}

#[cfg(test)]
mod tests;
