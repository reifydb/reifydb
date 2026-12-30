// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(all(target_os = "linux", target_env = "gnu"))]
use libc::mallinfo2;
use reifydb_core::metrics::registry::MetricsRegistry;
use reifydb_engine::engine::StandardEngine;
use reifydb_model::metrics::sample::MetricsSample;
#[cfg(not(target_arch = "wasm32"))]
use reifydb_sqlite::memory::global_memory_used;
use reifydb_store_operator::{api::Metrics, store::OperatorStore};
use reifydb_value::byte_size::ByteSize;

use crate::domains::proc::{process_status, read::ProcessStatus};

#[derive(Clone)]
pub struct Collectors {
	pub engine: StandardEngine,
	pub registry: MetricsRegistry,
}

pub fn collect_memory(c: &Collectors) -> Vec<MetricsSample> {
	let mut out = Vec::with_capacity(32);

	let proc_mem = process_status();
	let alloc = collect_allocator();

	push_allocator_samples(&mut out, &alloc);
	push_subsystem_samples(c, &mut out);
	push_operator_rollup(c, &mut out);
	push_operator_buffer(c, &mut out);
	push_sqlite_samples(&mut out);
	push_derived_samples(&mut out, &proc_mem, &alloc);

	out
}

#[cfg(not(target_arch = "wasm32"))]
fn push_sqlite_samples(out: &mut Vec<MetricsSample>) {
	out.push(MetricsSample::heap("sqlite", "memory_used_bytes", global_memory_used()));
}

#[cfg(target_arch = "wasm32")]
fn push_sqlite_samples(_out: &mut Vec<MetricsSample>) {}

#[inline]
fn push_allocator_samples(out: &mut Vec<MetricsSample>, alloc: &Option<AllocMem>) {
	if let Some(a) = alloc {
		out.push(MetricsSample::bytes("allocator", "heap_live_bytes", ByteSize::from_bytes(a.heap_live)));
		out.push(MetricsSample::bytes("allocator", "heap_free_bytes", ByteSize::from_bytes(a.heap_free)));
		out.push(MetricsSample::bytes("allocator", "heap_arena_bytes", ByteSize::from_bytes(a.heap_arena)));
		out.push(MetricsSample::bytes("allocator", "heap_mmap_bytes", ByteSize::from_bytes(a.heap_mmap)));
	}
}

#[inline]
fn push_subsystem_samples(c: &Collectors, out: &mut Vec<MetricsSample>) {
	out.extend(c.registry.collect());
	collect_dictionary(c, out);
}

#[inline]
fn push_operator_rollup(c: &Collectors, out: &mut Vec<MetricsSample>) {
	let heap: u64 = c.registry.collect_operators().iter().filter_map(|sample| sample.reading.heap_bytes()).sum();
	out.push(MetricsSample::heap("flow_operators", "resident_bytes", ByteSize::from_bytes(heap)));
}

#[inline]
fn push_operator_buffer(c: &Collectors, out: &mut Vec<MetricsSample>) {
	let Some(store) = c.engine.ioc().try_resolve::<OperatorStore>() else {
		return;
	};
	let metrics = store.buffer_metrics();
	out.push(MetricsSample::heap("operator_buffer", "backlog_bytes", metrics.backlog));
	out.push(MetricsSample::bytes("operator_buffer", "released_bytes", metrics.released));
	out.push(MetricsSample::count("operator_buffer", "persisted", metrics.persisted));
	out.push(MetricsSample::count("operator_buffer", "wakes", metrics.wakes));
	out.push(MetricsSample::count("operator_buffer", "tick_wakes", metrics.tick_wakes));
	out.push(MetricsSample::count("operator_buffer", "slices", metrics.slices));
}

#[inline]
fn push_derived_samples(out: &mut Vec<MetricsSample>, proc_mem: &Option<ProcessStatus>, alloc: &Option<AllocMem>) {
	let Some(p) = proc_mem else {
		return;
	};

	if p.rss_total > 0 {
		out.push(MetricsSample::ratio("derived", "mmap_share", p.rss_file as f64 / p.rss_total as f64));
	}

	if let Some(a) = alloc
		&& p.rss_anon > 0
	{
		out.push(MetricsSample::ratio(
			"derived",
			"heap_unused_ratio",
			(p.rss_anon as f64 - a.heap_live as f64) / p.rss_anon as f64,
		));
	}
}

fn collect_dictionary(c: &Collectors, out: &mut Vec<MetricsSample>) {
	let (count, bytes) = c.engine.dictionary_allocators().cached_entries();
	out.push(MetricsSample::count("dictionary", "cached_entry_count", count as u64));
	out.push(MetricsSample::heap("dictionary", "cached_entry_bytes", ByteSize::from_bytes(bytes)));
}

pub fn collect_mvcc(c: &Collectors) -> Vec<MetricsSample> {
	let mut out = Vec::with_capacity(9);
	push_mvcc(c, &mut out);
	out
}

pub fn collect_operators(c: &Collectors) -> Vec<MetricsSample> {
	c.registry.collect_operators()
}

fn push_mvcc(c: &Collectors, out: &mut Vec<MetricsSample>) {
	let commit = c.engine.done_until().0;
	let query = c.engine.query_done_until().0;
	let last = c.engine.current_version().map(|v| v.0).unwrap_or(commit);

	out.push(MetricsSample::version("mvcc", "commit_done_until", commit));
	out.push(MetricsSample::version("mvcc", "query_done_until", query));
	out.push(MetricsSample::version("mvcc", "last_allocated_version", last));
	out.push(MetricsSample::version("mvcc", "query_done_until_lag", last.saturating_sub(query)));
	out.push(MetricsSample::version("mvcc", "query_command_skew", commit.saturating_sub(query)));
	out.push(MetricsSample::count("mvcc", "oracle_window_count", c.engine.oracle_window_count() as u64));
}

struct AllocMem {
	heap_live: u64,
	heap_free: u64,
	heap_arena: u64,
	heap_mmap: u64,
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn collect_allocator() -> Option<AllocMem> {
	// SAFETY: mallinfo2 takes no arguments, reads only libc's own allocator statistics and returns the struct by
	// value, so the call carries no pointer, lifetime or aliasing obligation for the caller to uphold.
	let mi = unsafe { mallinfo2() };
	Some(AllocMem {
		heap_live: mi.uordblks as u64,
		heap_free: mi.fordblks as u64,
		heap_arena: mi.arena as u64,
		heap_mmap: mi.hblkhd as u64,
	})
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn collect_allocator() -> Option<AllocMem> {
	None
}
