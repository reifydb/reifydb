// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod label_width;

use std::{cmp::Reverse, collections::HashMap, fmt::Write};

use label_width::LabelWidth;

use crate::{
	category::{ALL_CATEGORIES, ProfilerCategory},
	intern::DimInterner,
	record::{AggregateRecord, DimIdx},
	spec::spec_for,
	summary::ProfilerSummary,
};

pub fn summary(summary: &ProfilerSummary, top_n: usize) -> String {
	let (totals, mut hot) = flow_aggregates(summary);
	let mut out = summary_header(&totals);

	if hot.is_empty() {
		out.push_str(" hot=[]");
		return out;
	}

	render_hot_rows(&mut out, summary, &mut hot, top_n);
	out
}

#[inline]
fn summary_header(totals: &FlowTotals) -> String {
	format!(
		"tick(proc={}us/{}c, apply_sum={}us/{}ops, lock_sum={}us)",
		totals.process_wall_us,
		totals.process_calls,
		totals.apply_total_us,
		totals.op_calls,
		totals.lock_total_us,
	)
}

#[inline]
fn render_hot_rows(out: &mut String, summary: &ProfilerSummary, hot: &mut [(FlowKey, HotEntry)], top_n: usize) {
	hot.sort_by_key(|b| Reverse(b.1.apply_us));
	out.push_str(" hot=[");
	for (i, (key, entry)) in hot.iter().take(top_n).enumerate() {
		if i > 0 {
			out.push_str(", ");
		}
		let label = resolve_label(summary.interner.as_deref(), key.0);
		let id = resolve_id(summary.interner.as_deref(), key.1);
		let _ = write!(
			out,
			"{}@{}={}us/{}lk/{}c/{}in/{}out",
			label, id, entry.apply_us, entry.lock_us, entry.calls, entry.input_rows, entry.output_rows,
		);
	}
	out.push(']');
}

pub fn summary_table(summary: &ProfilerSummary, top_n: usize) -> String {
	let mut out = String::new();
	let _ = writeln!(
		out,
		"profile scope={} total={}",
		summary.scope_name,
		fmt_us(summary.total_duration.microseconds().unwrap_or(0) as u64)
	);

	for cat in ALL_CATEGORIES {
		let cat_summary = summary.category(cat);
		if cat_summary.calls == 0 {
			continue;
		}

		match cat {
			ProfilerCategory::Flow => {
				let _ = writeln!(
					out,
					"  {}: {} calls, apply={}, lock={}",
					category_label(cat),
					cat_summary.calls,
					fmt_us(cat_summary.total_us),
					fmt_us(cat_summary.extras_sum[2]),
				);
				render_flow_rows(&mut out, summary, top_n);
			}
			_ => {
				let _ = writeln!(
					out,
					"  {}: {} calls, total={}",
					category_label(cat),
					cat_summary.calls,
					fmt_us(cat_summary.total_us),
				);
				render_non_flow_rows(&mut out, summary, cat, top_n);
			}
		}
	}

	out
}

pub fn aggregates_table(records: &[AggregateRecord], top_n: usize) -> String {
	let mut out = String::new();
	if records.is_empty() {
		out.push_str("profile (accumulator) empty\n");
		return out;
	}
	write_accumulator_header(&mut out, records);

	for cat in ALL_CATEGORIES {
		render_category(&mut out, records, cat, top_n);
	}

	out
}

#[inline]
fn write_accumulator_header(out: &mut String, records: &[AggregateRecord]) {
	let total_calls: u64 = records.iter().map(|r| r.calls).sum();
	let self_us: u64 = records.iter().map(|r| r.self_us).sum();
	let _ = writeln!(
		out,
		"profile (accumulator) {} records, {} calls, self={}",
		records.len(),
		total_calls,
		fmt_us(self_us)
	);
}

#[inline]
fn render_category(out: &mut String, records: &[AggregateRecord], cat: ProfilerCategory, top_n: usize) {
	let cat_records: Vec<&AggregateRecord> = records.iter().filter(|r| r.category == cat).collect();
	if cat_records.is_empty() {
		return;
	}
	let cat_calls: u64 = cat_records.iter().map(|r| r.calls).sum();
	let cat_self: u64 = cat_records.iter().map(|r| r.self_us).sum();
	let _ = writeln!(
		out,
		"  {}: {} records, {} calls, self={}",
		category_label(cat),
		cat_records.len(),
		cat_calls,
		fmt_us(cat_self)
	);

	let mut by_name: HashMap<&str, Vec<&AggregateRecord>> = HashMap::new();
	for r in &cat_records {
		by_name.entry(r.span_name.as_str()).or_default().push(*r);
	}
	let mut groups: Vec<(&str, Vec<&AggregateRecord>)> = by_name.into_iter().collect();
	groups.sort_by_key(|(_, recs)| Reverse(recs.iter().map(|r| r.total_us).sum::<u64>()));

	for (span_name, group) in groups {
		render_group(out, span_name, group, top_n);
	}
}

#[inline]
fn render_group(out: &mut String, span_name: &str, mut group: Vec<&AggregateRecord>, top_n: usize) {
	let group_total: u64 = group.iter().map(|r| r.total_us).sum();
	let group_self: u64 = group.iter().map(|r| r.self_us).sum();
	let group_calls: u64 = group.iter().map(|r| r.calls).sum();

	if group.len() == 1 && group[0].dimensions.is_empty() {
		let r = group[0];
		let p = r.histogram.percentiles();
		let _ = writeln!(
			out,
			"    {}  total={} self={} calls={} p50={} p75={} p90={} p95={} p100={}",
			span_name,
			fmt_us(r.total_us),
			fmt_us(r.self_us),
			r.calls,
			fmt_us(p.p50 as u64),
			fmt_us(p.p75 as u64),
			fmt_us(p.p90 as u64),
			fmt_us(p.p95 as u64),
			fmt_us(p.p100 as u64),
		);
		return;
	}

	let _ = writeln!(
		out,
		"    {} [{} ops, total={}, self={}, calls={}]",
		span_name,
		group.len(),
		fmt_us(group_total),
		fmt_us(group_self),
		group_calls,
	);

	group.sort_by_key(|b| Reverse(b.total_us));
	group.truncate(top_n);

	let labels: Vec<String> = group
		.iter()
		.map(|r| {
			if r.dimensions.is_empty() {
				"<no-dims>".to_string()
			} else {
				r.dimensions.join("@")
			}
		})
		.collect();
	let label_width_max = labels.iter().map(|s| LabelWidth::new(s.len())).max().unwrap_or(LabelWidth::new(0));

	let render_extras = spec_for(span_name).and_then(|spec| spec.render);
	for (i, r) in group.iter().enumerate() {
		let p = r.histogram.percentiles();
		let _ = write!(
			out,
			"      {:<width$}  total={} self={} calls={} p50={} p75={} p90={} p95={} p100={}",
			labels[i],
			fmt_us(r.total_us),
			fmt_us(r.self_us),
			r.calls,
			fmt_us(p.p50 as u64),
			fmt_us(p.p75 as u64),
			fmt_us(p.p90 as u64),
			fmt_us(p.p95 as u64),
			fmt_us(p.p100 as u64),
			width = label_width_max.width(),
		);
		if let Some(render) = render_extras {
			render(r, out);
		}
		let _ = writeln!(out);
	}
}

pub fn fmt_us(us: u64) -> String {
	if us < 1_000 {
		format!("{}us", us)
	} else if us < 1_000_000 {
		format!("{:.1}ms", us as f64 / 1_000.0)
	} else {
		format!("{:.1}s", us as f64 / 1_000_000.0)
	}
}

#[derive(Default)]
struct FlowTotals {
	apply_total_us: u64,
	op_calls: u32,
	process_wall_us: u64,
	process_calls: u32,
	lock_total_us: u64,
}

#[derive(Default, Clone)]
struct HotEntry {
	apply_us: u64,
	lock_us: u64,
	calls: u32,
	input_rows: u64,
	output_rows: u64,
}

type FlowKey = (DimIdx, DimIdx);

fn flow_aggregates(summary: &ProfilerSummary) -> (FlowTotals, Vec<(FlowKey, HotEntry)>) {
	let mut totals = FlowTotals::default();
	let mut aggregates: HashMap<FlowKey, HotEntry> = HashMap::new();

	for r in &summary.records {
		if r.category_id != ProfilerCategory::Flow as u8 {
			continue;
		}
		let is_apply = r.dim_indices[0] != 0 || r.dim_indices[1] != 0;
		if is_apply {
			totals.apply_total_us = totals.apply_total_us.saturating_add(r.duration_us as u64);
			totals.op_calls = totals.op_calls.saturating_add(1);
			totals.lock_total_us = totals.lock_total_us.saturating_add(r.extras[2]);
			let entry = aggregates.entry((r.dim_indices[0], r.dim_indices[1])).or_default();
			entry.apply_us = entry.apply_us.saturating_add(r.duration_us as u64);
			entry.lock_us = entry.lock_us.saturating_add(r.extras[2]);
			entry.calls = entry.calls.saturating_add(1);
			entry.input_rows = entry.input_rows.saturating_add(r.extras[0]);
			entry.output_rows = entry.output_rows.saturating_add(r.extras[1]);
		} else {
			totals.process_wall_us = totals.process_wall_us.saturating_add(r.duration_us as u64);
			totals.process_calls = totals.process_calls.saturating_add(1);
		}
	}

	(totals, aggregates.into_iter().collect())
}

fn render_flow_rows(out: &mut String, summary: &ProfilerSummary, top_n: usize) {
	let (_, mut hot) = flow_aggregates(summary);
	hot.sort_by_key(|b| Reverse(b.1.apply_us));
	hot.truncate(top_n);

	if hot.is_empty() {
		return;
	}

	let labels: Vec<String> = hot
		.iter()
		.map(|(key, _)| {
			let label = resolve_label(summary.interner.as_deref(), key.0);
			let id = resolve_id(summary.interner.as_deref(), key.1);
			format!("{}@{}", label, id)
		})
		.collect();
	let label_width_max = labels.iter().map(|s| LabelWidth::new(s.len())).max().unwrap_or(LabelWidth::new(0));

	for (i, (_, entry)) in hot.iter().enumerate() {
		let _ = writeln!(
			out,
			"    {:<width$}  apply={} calls={} lock={} io={}->{}",
			labels[i],
			fmt_us(entry.apply_us),
			entry.calls,
			fmt_us(entry.lock_us),
			entry.input_rows,
			entry.output_rows,
			width = label_width_max.width(),
		);
	}
}

fn render_non_flow_rows(out: &mut String, summary: &ProfilerSummary, cat: ProfilerCategory, top_n: usize) {
	let mut agg: HashMap<u64, (u64, u64)> = HashMap::new();
	for r in &summary.records {
		if r.category_id != cat as u8 {
			continue;
		}
		let entry = agg.entry(r.callsite_id).or_insert((0, 0));
		entry.0 = entry.0.saturating_add(r.duration_us as u64);
		entry.1 = entry.1.saturating_add(1);
	}
	let mut sorted: Vec<(u64, (u64, u64))> = agg.into_iter().collect();
	sorted.sort_by_key(|b| Reverse(b.1.0));
	sorted.truncate(top_n);

	if sorted.is_empty() {
		return;
	}

	let labels: Vec<String> = sorted.iter().map(|(callsite, _)| format!("span#{}", callsite)).collect();
	let label_width_max = labels.iter().map(|s| LabelWidth::new(s.len())).max().unwrap_or(LabelWidth::new(0));

	for (i, (_, (total, calls))) in sorted.iter().enumerate() {
		let _ = writeln!(
			out,
			"    {:<width$}  total={} calls={}",
			labels[i],
			fmt_us(*total),
			calls,
			width = label_width_max.width(),
		);
	}
}

fn resolve_label(interner: Option<&DimInterner>, idx: DimIdx) -> String {
	let resolved = interner.and_then(|i| i.resolve(idx));
	match resolved {
		Some(s) if !s.is_empty() => s,
		_ => "?".to_string(),
	}
}

fn resolve_id(interner: Option<&DimInterner>, idx: DimIdx) -> String {
	interner.and_then(|i| i.resolve(idx)).filter(|s| !s.is_empty()).unwrap_or_else(|| idx.to_string())
}

fn category_label(c: ProfilerCategory) -> &'static str {
	match c {
		ProfilerCategory::Query => "Query",
		ProfilerCategory::Txn => "Txn",
		ProfilerCategory::Storage => "Storage",
		ProfilerCategory::Plan => "Plan",
		ProfilerCategory::Flow => "Flow",
		ProfilerCategory::EphemeralSubscription => "EphemeralSubscription",
		ProfilerCategory::Server => "Server",
		ProfilerCategory::Wire => "Wire",
		ProfilerCategory::Auth => "Auth",
		ProfilerCategory::Catalog => "Catalog",
		ProfilerCategory::Engine => "Engine",
		ProfilerCategory::Mutate => "Mutate",
		ProfilerCategory::Transport => "Transport",
		ProfilerCategory::Task => "Task",
		ProfilerCategory::Policy => "Policy",
		ProfilerCategory::ExternC => "ExternC",
		ProfilerCategory::Cache => "Cache",
		ProfilerCategory::RowShape => "RowShape",
		ProfilerCategory::Api => "Api",
		ProfilerCategory::Actor => "Actor",
		ProfilerCategory::Lifecycle => "Lifecycle",
		ProfilerCategory::Queue => "Queue",
	}
}

#[cfg(test)]
mod tests;
