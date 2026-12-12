// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Reverse, collections::HashMap, sync::Arc};

use reifydb_profiler::{
	category::ProfilerCategory,
	intern::DimInterner,
	percentile::PercentileHistogram,
	record::{AggregateRecord, SpanIdent, extras::Extras},
};

use super::instruments::ProfilerInstruments;

pub struct ProfilerAccumulator {
	records: HashMap<SpanIdent, AggregateRecord>,
	capacity: usize,
	instruments: Arc<ProfilerInstruments>,
}

impl ProfilerAccumulator {
	pub fn new(capacity: usize, instruments: Arc<ProfilerInstruments>) -> Self {
		instruments.accumulator_capacity.set(capacity as f64);
		Self {
			records: HashMap::with_capacity(capacity.min(4096)),
			capacity,
			instruments,
		}
	}

	pub fn upsert(
		&mut self,
		ident: SpanIdent,
		span_name: &'static str,
		duration_us: u32,
		self_us: u32,
		extras: &[u64; Extras::MAX.count()],
		interner: &DimInterner,
	) {
		if let Some(existing) = self.records.get_mut(&ident) {
			existing.fold(duration_us, self_us, extras);
			return;
		}
		if self.records.len() >= self.capacity {
			self.evict_lfu();
		}
		let mut new_record = AggregateRecord {
			category: ident.category,
			span_name: span_name.to_string(),
			dimensions: resolve_dims(&ident, interner),
			calls: 0,
			total_us: 0,
			self_us: 0,
			histogram: PercentileHistogram::new(),
			extras_sum: [0; Extras::MAX.count()],
		};
		new_record.fold(duration_us, self_us, extras);
		self.records.insert(ident, new_record);
		self.instruments.accumulator_size.set(self.records.len() as f64);
	}

	pub fn top_n(&self, category: ProfilerCategory, n: usize) -> Vec<AggregateRecord> {
		let mut filtered: Vec<&AggregateRecord> =
			self.records.values().filter(|r| r.category == category).collect();
		filtered.sort_by_key(|r| Reverse(r.total_us));
		filtered.into_iter().take(n).cloned().collect()
	}

	pub fn all(&self) -> Vec<AggregateRecord> {
		self.records.values().cloned().collect()
	}

	pub fn drain(&mut self) -> Vec<(SpanIdent, AggregateRecord)> {
		let out: Vec<(SpanIdent, AggregateRecord)> = self.records.drain().collect();
		self.instruments.accumulator_size.set(0.0);
		out
	}

	pub fn absorb(&mut self, ident: SpanIdent, record: AggregateRecord) {
		if let Some(existing) = self.records.get_mut(&ident) {
			existing.calls = existing.calls.saturating_add(record.calls);
			existing.total_us = existing.total_us.saturating_add(record.total_us);
			existing.self_us = existing.self_us.saturating_add(record.self_us);
			existing.histogram.merge(&record.histogram);
			for (sum, add) in existing.extras_sum.iter_mut().zip(record.extras_sum) {
				*sum = sum.saturating_add(add);
			}
			return;
		}
		if self.records.len() >= self.capacity {
			self.evict_lfu();
		}
		self.records.insert(ident, record);
		self.instruments.accumulator_size.set(self.records.len() as f64);
	}

	pub fn len(&self) -> usize {
		self.records.len()
	}

	pub fn is_empty(&self) -> bool {
		self.records.is_empty()
	}

	fn evict_lfu(&mut self) {
		let mut victim: Option<(SpanIdent, u64)> = None;
		for (ident, record) in &self.records {
			let calls = record.calls;
			match victim {
				None => victim = Some((*ident, calls)),
				Some((_, v_calls)) if calls < v_calls => victim = Some((*ident, calls)),
				_ => {}
			}
		}
		if let Some((ident, _)) = victim {
			self.records.remove(&ident);
			self.instruments.accumulator_evictions.inc();
		}
	}
}

fn resolve_dims(ident: &SpanIdent, interner: &DimInterner) -> Vec<String> {
	let mut dims = Vec::new();
	for idx in ident.dim_indices {
		if let Some(s) = interner.resolve(idx) {
			dims.push(s);
		} else {
			dims.push(String::new());
		}
	}
	while dims.last().map(|s| s.is_empty()).unwrap_or(false) {
		dims.pop();
	}
	dims
}

#[cfg(test)]
mod tests;
