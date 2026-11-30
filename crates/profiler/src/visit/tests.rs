// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_runtime::sync::mutex::Mutex;
use tracing::{
	Subscriber, debug_span,
	span::{Attributes, Id},
	subscriber::with_default,
};
use tracing_subscriber::{
	Layer, Registry,
	layer::{Context, SubscriberExt},
	registry::LookupSpan,
};

use super::*;
use crate::spec::spec_for;

struct CaptureLayer {
	captured: Arc<Mutex<Option<SpecFields>>>,
}

impl<S> Layer<S> for CaptureLayer
where
	S: Subscriber + for<'a> LookupSpan<'a>,
{
	fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
		let Some(name) = ctx.span(id).map(|s| s.name()) else {
			return;
		};
		let Some(spec) = spec_for(name) else {
			return;
		};
		let mut v = SpecFields::new(spec);
		attrs.record(&mut v);
		*self.captured.lock() = Some(v);
	}
}

fn capture(build: impl FnOnce()) -> SpecFields {
	let captured = Arc::new(Mutex::new(None));
	let layer = CaptureLayer {
		captured: captured.clone(),
	};
	let subscriber = Registry::default().with(layer);
	with_default(subscriber, build);
	let taken = captured.lock().clone();
	taken.expect("a span matching a spec must be captured")
}

#[test]
fn apply_fields_land_in_the_slots_its_spec_declares() {
	let captured = capture(|| {
		let _span = debug_span!(
			"flow::engine::apply",
			node_type = "map",
			operator_id = 79u64,
			input_rows = 10u64,
			output_rows = 7u64,
			apply_time_us = 250u64,
			lock_wait_us = 5u64,
		);
	});
	assert_eq!(captured.dims()[0], "map");
	assert_eq!(captured.dims()[1], "op79", "operator_id must label the second dimension");
	assert_eq!(captured.extras(), &[10, 7, 5, 0]);
	assert_eq!(captured.duration_override(), Some(250));
}

#[test]
fn a_span_without_a_duration_override_field_reports_none() {
	let captured = capture(|| {
		let _span = debug_span!(
			"flow::state::range_limited",
			site = "timer::hydrate_probe",
			operator_id = 7u64,
			rows_read = 12u64,
			rows_tombstoned = 4u64,
		);
	});
	assert_eq!(captured.duration_override(), None);
	assert_eq!(captured.dims()[0], "timer::hydrate_probe");
	assert_eq!(captured.dims()[1], "op7");
	assert_eq!(captured.extras()[0], 12);
	assert_eq!(captured.extras()[1], 4);
}

#[test]
fn a_debug_formatted_dimension_loses_its_quotes() {
	let captured = capture(|| {
		let _span = debug_span!("flow::state::range_limited", site = ?"forget_pass::range", operator_id = 1u64);
	});
	assert_eq!(captured.dims()[0], "forget_pass::range");
}

#[test]
fn a_field_the_spec_does_not_declare_is_ignored() {
	let captured = capture(|| {
		let _span = debug_span!(
			"flow::state::range_limited",
			site = "forget_pass::range",
			operator_id = 1u64,
			rows_read = 5u64,
			rows_tombstoned = 0u64,
			num_parents = 9u64,
		);
	});
	assert_eq!(captured.extras()[2], 0, "an undeclared field must not reach a slot");
	assert_eq!(captured.extras()[3], 0);
}
