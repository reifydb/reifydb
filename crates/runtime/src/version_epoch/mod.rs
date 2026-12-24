// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod fine_samples;
pub mod samples;

use std::{
	collections::BTreeMap,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use fine_samples::FineSamples;
use reifydb_model::epoch::{BucketIndex, EpochSeconds, EpochSpan};
use reifydb_value::value::duration::Duration;
use samples::Samples;

use crate::sync::{mutex::Mutex, rwlock::RwLock};

const COARSE_BUCKET_DEFAULT: EpochSpan = EpochSpan::new(60);

pub const TTL_MIN: Duration = Duration::from_seconds_const(1);

#[derive(Clone, Copy, Debug)]
pub struct EpochSampling {
	pub fine_samples: usize,
	pub coarse_bucket: EpochSpan,
	pub samples_max: Samples,
}

impl Default for EpochSampling {
	fn default() -> Self {
		Self {
			fine_samples: FineSamples::DEFAULT.samples(),
			coarse_bucket: COARSE_BUCKET_DEFAULT,
			samples_max: Samples::DEFAULT,
		}
	}
}

impl EpochSampling {
	pub fn guaranteed_coverage(&self) -> EpochSpan {
		EpochSpan::new(
			(self.samples_max.samples().saturating_sub(self.fine_samples) as u64)
				.saturating_mul(self.coarse_bucket.seconds()),
		)
	}
}

#[derive(Clone, Debug)]
pub struct VersionEpoch {
	inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
	sealed: RwLock<BTreeMap<EpochSeconds, u64>>,
	sampling: RwLock<EpochSampling>,
	open: Mutex<OpenBucket>,
	unresolved_lookups: AtomicU64,
}

#[derive(Debug, Default, Clone, Copy)]
struct OpenBucket {
	bucket: BucketIndex,
	max: u64,
}

impl OpenBucket {
	fn at_or_before(&self, target: EpochSeconds) -> Option<u64> {
		(self.max != 0 && target >= self.bucket.end()).then_some(self.max)
	}

	fn admit(&mut self, bucket: BucketIndex, version: u64) -> Option<Self> {
		if bucket < self.bucket {
			return None;
		}
		if bucket == self.bucket {
			self.max = self.max.max(version);
			return None;
		}
		let sealed = *self;
		self.bucket = bucket;
		self.max = version;
		(sealed.max != 0).then_some(sealed)
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochStats {
	pub samples: usize,
	pub coverage: EpochSpan,
	pub unresolved_lookups: u64,
}

impl Default for VersionEpoch {
	fn default() -> Self {
		Self::new()
	}
}

impl VersionEpoch {
	pub fn new() -> Self {
		Self::with_sampling(EpochSampling::default())
	}

	pub fn with_sampling(sampling: EpochSampling) -> Self {
		Self {
			inner: Arc::new(Inner {
				sealed: RwLock::new(BTreeMap::new()),
				sampling: RwLock::new(sampling),
				open: Mutex::new(OpenBucket::default()),
				unresolved_lookups: AtomicU64::new(0),
			}),
		}
	}

	pub fn sampling(&self) -> EpochSampling {
		*self.inner.sampling.read()
	}

	pub fn set_sampling(&self, sampling: EpochSampling) {
		*self.inner.sampling.write() = sampling;
		let mut sealed = self.inner.sealed.write();
		if sealed.len() > sampling.samples_max.samples() {
			compact(&mut sealed, &sampling);
		}
	}

	pub fn record(&self, now: EpochSeconds, version: u64) {
		if version == 0 {
			return;
		}
		let Some(sealed) = self.inner.open.lock().admit(now.bucket(), version) else {
			return;
		};
		self.seal(sealed.bucket.end(), sealed.max);
	}

	fn seal(&self, at: EpochSeconds, version: u64) {
		let sampling = *self.inner.sampling.read();
		let mut sealed = self.inner.sealed.write();
		merge_max(&mut sealed, at, version);
		if sealed.len() > sampling.samples_max.samples() {
			compact(&mut sealed, &sampling);
		}
	}

	pub fn backfill(&self, at: EpochSeconds, version: u64) {
		if version == 0 {
			return;
		}
		let sampling = *self.inner.sampling.read();
		let mut sealed = self.inner.sealed.write();
		merge_max(&mut sealed, at, version);
		if sealed.len() > sampling.samples_max.samples() {
			compact(&mut sealed, &sampling);
		}
	}

	pub fn version_at_or_before(&self, target: EpochSeconds) -> Option<u64> {
		if let Some(version) = self.inner.open.lock().at_or_before(target) {
			return Some(version);
		}
		let resolved = self.inner.sealed.read().range(..=target).next_back().map(|(_, version)| *version);
		if resolved.is_none() {
			self.inner.unresolved_lookups.fetch_add(1, Ordering::Relaxed);
		}
		resolved
	}

	pub fn sample_count(&self) -> usize {
		self.inner.sealed.read().len()
	}

	pub fn stats(&self) -> EpochStats {
		let open = *self.inner.open.lock();
		let open_end = (open.max != 0).then(|| open.bucket.end());

		let sealed = self.inner.sealed.read();
		let oldest = sealed.keys().next().copied().or(open_end);
		let newest = open_end.or_else(|| sealed.keys().next_back().copied());
		let coverage = match (oldest, newest) {
			(Some(oldest), Some(newest)) => newest.since(oldest),
			_ => EpochSpan::default(),
		};

		EpochStats {
			samples: sealed.len(),
			coverage,
			unresolved_lookups: self.inner.unresolved_lookups.load(Ordering::Relaxed),
		}
	}
}

fn merge_max(samples: &mut BTreeMap<EpochSeconds, u64>, key: EpochSeconds, version: u64) {
	let held = samples.entry(key).or_insert(version);
	if *held < version {
		*held = version;
	}
}

fn compact(samples: &mut BTreeMap<EpochSeconds, u64>, sampling: &EpochSampling) {
	if !sampling.coarse_bucket.is_zero() {
		let coarse_len = samples.len().saturating_sub(sampling.fine_samples);
		let mut drops = Vec::new();
		let mut kept_bucket: Option<u64> = None;
		for &key in samples.keys().take(coarse_len) {
			let bucket = key.seconds() / sampling.coarse_bucket.seconds();
			match kept_bucket {
				Some(previous) if previous == bucket => drops.push(key),
				_ => kept_bucket = Some(bucket),
			}
		}
		for key in drops {
			samples.remove(&key);
		}
	}

	while samples.len() > sampling.samples_max.samples() {
		let oldest = *samples.keys().next().expect("samples is non-empty during compaction");
		samples.remove(&oldest);
	}
}

#[cfg(test)]
mod tests;
