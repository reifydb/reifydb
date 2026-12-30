// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::array;

use reifydb_model::{common::CommitVersion, interface::catalog::object::ObjectId};
use reifydb_transaction_api::{
	error::TransactionError,
	watermark::{
		HydrateRule, WatermarkValue,
		map::{Watermark, WatermarkMap},
	},
};
use reifydb_value::{error::ValueError, reifydb_assertions, value::datetime::DateTime};

const WIDTH: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Published {
	pub output_watermark: DateTime,
	pub at: CommitVersion,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishedWatermark {
	Unpublished,
	Withheld,
	Visible(DateTime),
}

#[derive(Clone, Default)]
pub struct OutputWatermarks {
	map: WatermarkMap<Published>,
}

impl OutputWatermarks {
	pub fn publish(&self, output: ObjectId, output_watermark: DateTime, at: CommitVersion) {
		reifydb_assertions! {
			assert!(
				at > CommitVersion(0),
				"an output watermark was published at version zero; every consumer past version \
				 zero would resolve it as visible, including transactions that ran before the \
				 output watermark was established"
			);
		}
		self.map.advance(
			output,
			Published {
				output_watermark: DateTime::from_millis(output_watermark.to_millis()),
				at,
			},
		);
	}

	pub fn resolve(&self, output: ObjectId, version: CommitVersion) -> PublishedWatermark {
		match self.map.get(output) {
			None => PublishedWatermark::Unpublished,
			Some(Watermark::Settled(published)) if published.at < version => {
				PublishedWatermark::Visible(published.output_watermark)
			}
			Some(_) => PublishedWatermark::Withheld,
		}
	}

	pub fn remove(&self, output: ObjectId) {
		self.map.remove(output);
	}

	pub fn map(&self) -> &WatermarkMap<Published> {
		&self.map
	}

	pub fn hydrate(&self, entries: Vec<(ObjectId, Published)>) {
		self.map.hydrate(entries, HydrateRule::Provisional);
	}
}

impl WatermarkValue for Published {
	fn merge(current: Self, provisional: bool, next: Self) -> Option<Self> {
		(provisional || next.output_watermark > current.output_watermark).then_some(next)
	}

	fn encode(&self) -> Vec<u8> {
		let mut bytes = Vec::with_capacity(WIDTH);
		bytes.extend_from_slice(&self.output_watermark.to_millis().to_be_bytes());
		bytes.extend_from_slice(&self.at.0.to_be_bytes());
		bytes
	}

	fn decode(bytes: &[u8]) -> Result<Self, ValueError> {
		let bytes: [u8; WIDTH] = bytes.try_into().map_err(|_| TransactionError::WatermarkValueWidth {
			expected: WIDTH,
			actual: bytes.len(),
		})?;
		Ok(Published {
			output_watermark: DateTime::from_millis(i64::from_be_bytes(array::from_fn(|i| bytes[i]))),
			at: CommitVersion(u64::from_be_bytes(array::from_fn(|i| bytes[8 + i]))),
		})
	}
}
