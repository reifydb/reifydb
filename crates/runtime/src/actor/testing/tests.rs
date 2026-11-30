// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

struct CounterActor;

impl Actor for CounterActor {
	type State = i64;
	type Message = CounterMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {
		0
	}

	fn handle(&self, state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		match msg {
			CounterMessage::Inc => *state += 1,
			CounterMessage::Set(v) => *state = v,
			CounterMessage::Stop => return Directive::Stop,
		}
		Directive::Continue
	}

	fn idle(&self, _ctx: &Context<Self::Message>) -> Directive {
		Directive::Park
	}
}

#[derive(Debug)]
enum CounterMessage {
	Inc,
	Set(i64),
	Stop,
}

#[test]
fn test_harness_basic() {
	let mut harness = TestHarness::new(CounterActor);

	harness.send(CounterMessage::Inc);
	harness.send(CounterMessage::Inc);
	harness.send(CounterMessage::Inc);

	assert_eq!(harness.mailbox_len(), 3);

	let flows = harness.process_all();

	assert_eq!(flows.len(), 3);
	assert!(flows.iter().all(|f| *f == Directive::Continue));
	assert_eq!(*harness.state(), 3);
}

#[test]
fn test_harness_stops_on_stop() {
	let mut harness = TestHarness::new(CounterActor);

	harness.send(CounterMessage::Inc);
	harness.send(CounterMessage::Stop);

	harness.send(CounterMessage::Inc);

	let flows = harness.process_all();

	assert_eq!(flows.len(), 2);
	assert_eq!(flows[1], Directive::Stop);
	assert_eq!(*harness.state(), 1);
	assert_eq!(harness.mailbox_len(), 1);
}

#[test]
fn test_harness_process_one() {
	let mut harness = TestHarness::new(CounterActor);

	harness.send(CounterMessage::Set(42));
	harness.send(CounterMessage::Inc);

	assert_eq!(harness.process_one(), Some(Directive::Continue));
	assert_eq!(*harness.state(), 42);

	assert_eq!(harness.process_one(), Some(Directive::Continue));
	assert_eq!(*harness.state(), 43);

	assert_eq!(harness.process_one(), None);
}

#[test]
fn test_harness_idle() {
	let mut harness = TestHarness::new(CounterActor);

	let flow = harness.idle();
	assert_eq!(flow, Directive::Park);
}
