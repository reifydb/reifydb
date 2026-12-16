// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::Catalog;
use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{
	common::CommitVersion,
	interface::catalog::config::{ConfigKey, GetConfig},
	key::{any::TaggedKey, system::VersionEpochKey},
	return_internal_error,
};
use reifydb_engine::engine::StandardEngine;
use reifydb_runtime::version_epoch::{BUCKET_WIDTH, EpochSeconds, EpochSpan};
use reifydb_transaction::multi::RangeScope;
use reifydb_value::{error::ValueError, value::identity::IdentityId};

use crate::engine::LifecycleEngine;

const RANGE_BATCH: usize = 256;

const SAMPLE_WIDTH: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sample {
	pub at: EpochSeconds,
	pub version: u64,
}

pub struct EpochLog<E: LifecycleEngine = StandardEngine> {
	engine: E,
	catalog: Catalog,
	last: Option<(EpochSeconds, u64)>,
}

impl<E: LifecycleEngine> EpochLog<E> {
	pub fn new(engine: E) -> Self {
		let catalog = engine.catalog();
		Self {
			engine,
			catalog,
			last: None,
		}
	}

	pub fn write(&mut self, at: EpochSeconds, version: CommitVersion) -> Result<bool, ValueError> {
		if version.0 == 0 {
			return Ok(false);
		}

		let period = self.period_of(at);
		if let Some((last_period, settled_at)) = self.last
			&& last_period == period
			&& version.0 <= settled_at
		{
			return Ok(false);
		}

		let mut txn = self.engine.begin_command(IdentityId::system())?;
		txn.set(vec![(VersionEpochKey::new(period).into(), encode(at, version).into_bytes())])?;
		let committed = txn.commit_unchecked()?.version;

		self.last = Some((period, committed.0.max(version.0)));
		Ok(true)
	}

	pub fn read_since(&self, oldest: EpochSeconds, now: EpochSeconds) -> Result<Vec<Sample>, ValueError> {
		let bucket = self.bucket();
		let mut samples = Vec::new();

		let txn = self.engine.begin_query(IdentityId::system())?;
		for entry in txn.range(VersionEpochKey::at_or_before(now), RangeScope::All, RANGE_BATCH) {
			let entry = entry?;
			let TaggedKey::VersionEpoch(key) = &entry.key else {
				continue;
			};
			if key.bucket.plus(bucket) <= oldest {
				break;
			}
			let Some(sample) = decode(EncodedPodRow::view(&entry.bytes)) else {
				return_internal_error!(
					"epoch log sample in bucket {} is not a {SAMPLE_WIDTH} byte sample",
					key.bucket.seconds()
				)
			};
			if sample.at >= oldest {
				samples.push(sample);
			}
		}

		samples.sort_unstable_by_key(|sample| sample.at);
		Ok(samples)
	}

	pub fn expired_before(&self, oldest: EpochSeconds, budget: usize) -> Result<Vec<VersionEpochKey>, ValueError> {
		let mut expired = Vec::new();

		let txn = self.engine.begin_query(IdentityId::system())?;
		for entry in txn.range(VersionEpochKey::older_than(oldest), RangeScope::All, RANGE_BATCH) {
			let entry = entry?;
			let Some(sample) = decode(EncodedPodRow::view(&entry.bytes)) else {
				continue;
			};
			if sample.at >= oldest {
				continue;
			}
			let TaggedKey::VersionEpoch(key) = entry.key else {
				return_internal_error!("epoch log scan yielded a key that is not a VersionEpochKey")
			};
			expired.push(key);
			if expired.len() >= budget {
				break;
			}
		}

		Ok(expired)
	}

	pub fn durable_count(&self) -> Result<u64, ValueError> {
		let txn = self.engine.begin_query(IdentityId::system())?;
		let mut count = 0u64;
		for entry in txn.range(
			VersionEpochKey::at_or_before(EpochSeconds::new(u64::MAX)),
			RangeScope::All,
			RANGE_BATCH,
		) {
			entry?;
			count += 1;
		}
		Ok(count)
	}

	fn bucket(&self) -> EpochSpan {
		let seconds = self.catalog.get_config_duration(ConfigKey::EpochBucketInterval).to_std().as_secs();
		assert!(
			seconds >= BUCKET_WIDTH.seconds(),
			"EpochBucketInterval resolved to {seconds}s, below the {}s epoch resolution: bucketing by it \
			 would divide by zero or file every sample under one period",
			BUCKET_WIDTH.seconds()
		);
		EpochSpan::new(seconds)
	}

	fn period_of(&self, at: EpochSeconds) -> EpochSeconds {
		let bucket = self.bucket().seconds();
		EpochSeconds::new(at.seconds() - (at.seconds() % bucket))
	}
}

fn encode(at: EpochSeconds, version: CommitVersion) -> EncodedPodRow {
	let mut bytes = Vec::with_capacity(SAMPLE_WIDTH);
	bytes.extend_from_slice(&at.seconds().to_be_bytes());
	bytes.extend_from_slice(&version.0.to_be_bytes());
	EncodedPodRow::new(&bytes)
}

fn decode(row: &EncodedPodRow) -> Option<Sample> {
	let bytes = row.body();
	if bytes.len() != SAMPLE_WIDTH {
		return None;
	}
	Some(Sample {
		at: EpochSeconds::new(u64::from_be_bytes(bytes[..8].try_into().ok()?)),
		version: u64::from_be_bytes(bytes[8..].try_into().ok()?),
	})
}
