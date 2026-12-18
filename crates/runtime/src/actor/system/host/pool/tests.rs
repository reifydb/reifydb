// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fmt::Debug,
	sync::{Arc, Mutex},
};

use tracing::{
	Event, Metadata, Subscriber,
	field::{Field, Visit},
	span::{Attributes, Id, Record},
	subscriber::with_default,
};

use super::*;
use crate::context::clock::MockClock;

#[derive(Default)]
struct Wait {
	actor: Option<String>,
	waited_us: Option<u64>,
}

impl Visit for Wait {
	fn record_str(&mut self, field: &Field, value: &str) {
		if field.name() == "actor" {
			self.actor = Some(value.to_string());
		}
	}

	fn record_u64(&mut self, field: &Field, value: u64) {
		if field.name() == "waited_us" {
			self.waited_us = Some(value);
		}
	}

	fn record_debug(&mut self, _field: &Field, _value: &dyn Debug) {}
}

#[derive(Clone, Default)]
struct Opened {
	spans: Arc<Mutex<Vec<(&'static str, Option<String>, Option<u64>)>>>,
}

impl Subscriber for Opened {
	fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
		true
	}

	fn new_span(&self, attrs: &Attributes<'_>) -> Id {
		let mut wait = Wait::default();
		attrs.record(&mut wait);
		self.spans.lock().unwrap().push((attrs.metadata().name(), wait.actor, wait.waited_us));
		Id::from_u64(1)
	}

	fn record(&self, _span: &Id, _values: &Record<'_>) {}

	fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

	fn event(&self, _event: &Event<'_>) {}

	fn enter(&self, _span: &Id) {}

	fn exit(&self, _span: &Id) {}
}

#[test]
fn a_received_message_reports_the_time_since_its_send_under_the_actor_name() {
	let mock = MockClock::new(1_000);
	let clock = Clock::Mock(mock.clone());
	let sent_at = clock.instant();
	mock.advance_micros(1_200_000);

	let opened = Opened::default();
	with_default(opened.clone(), || report_mailbox_wait("flow-7", &clock, &sent_at));

	assert_eq!(
		*opened.spans.lock().unwrap(),
		vec![("actor::mailbox::wait", Some("flow-7".to_string()), Some(1_200_000))]
	);
}

#[derive(Default)]
struct Handled {
	lane: Option<String>,
	actor: Option<String>,
	handled_us: Option<u64>,
}

impl Visit for Handled {
	fn record_str(&mut self, field: &Field, value: &str) {
		match field.name() {
			"lane" => self.lane = Some(value.to_string()),
			"actor" => self.actor = Some(value.to_string()),
			_ => {}
		}
	}

	fn record_u64(&mut self, field: &Field, value: u64) {
		if field.name() == "handled_us" {
			self.handled_us = Some(value);
		}
	}

	fn record_debug(&mut self, _field: &Field, _value: &dyn Debug) {}
}

#[derive(Clone, Default)]
struct HandledSpans {
	spans: Arc<Mutex<Vec<(&'static str, Option<String>, Option<String>, Option<u64>)>>>,
}

impl Subscriber for HandledSpans {
	fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
		true
	}

	fn new_span(&self, attrs: &Attributes<'_>) -> Id {
		let mut handled = Handled::default();
		attrs.record(&mut handled);
		self.spans.lock().unwrap().push((
			attrs.metadata().name(),
			handled.lane,
			handled.actor,
			handled.handled_us,
		));
		Id::from_u64(1)
	}

	fn record(&self, _span: &Id, _values: &Record<'_>) {}

	fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

	fn event(&self, _event: &Event<'_>) {}

	fn enter(&self, _span: &Id) {}

	fn exit(&self, _span: &Id) {}
}

#[test]
fn a_handled_message_reports_its_run_time_under_the_lane_and_actor_name() {
	// The handler time per lane is the only signal that a slow handler landed on a latency lane;
	// without the lane dim a 300 ms storage pass and a 300 ms signal handler look the same.
	let mock = MockClock::new(1_000);
	let clock = Clock::Mock(mock.clone());
	let started_at = clock.instant();
	mock.advance_micros(300_000);

	let spans = HandledSpans::default();
	with_default(spans.clone(), || report_handle("signal", "event-bus", &clock, &started_at));

	assert_eq!(
		*spans.spans.lock().unwrap(),
		vec![("actor::handle", Some("signal".to_string()), Some("event-bus".to_string()), Some(300_000))]
	);
}
