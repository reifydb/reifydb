// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::{
		Arc, LazyLock,
		atomic::{AtomicBool, Ordering},
	},
	thread,
};

use reifydb::{
	model::{
		interface::{catalog::flow::OperatorId, flow::OperatorCapability},
		operator_with::ApplyWith,
	},
	runtime::{
		context::clock::{Clock, MockClock},
		sync::{condvar::Condvar, mutex::Mutex},
	},
	sdk::{
		error::SdkError,
		flow::operator::{
			NostateOperator, OperatorMetadata,
			column::operator::OperatorColumn,
			context::{GuestContext, Nostate},
			kind::{NostateKind, OperatorKind},
			parameter::OperatorParameter,
			view::ChangeView,
		},
	},
	sub::api::subsystem::HealthStatus,
	value::{config::ExtensionParams, value::duration::Duration as ValueDuration},
};
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::value::{constraint::TypeConstraint, value_type::ValueType};

const TICK: ValueDuration = ValueDuration::from_milliseconds_const(20);

const JUMP: ValueDuration = ValueDuration::from_seconds_const(31);

static GATE: LazyLock<Gate> = LazyLock::new(Gate::new);

struct Gate {
	state: Mutex<GateState>,
	changed: Condvar,
}

struct GateState {
	entered: bool,
	open: bool,
}

impl Gate {
	fn new() -> Self {
		Self {
			state: Mutex::new(GateState {
				entered: false,
				open: false,
			}),
			changed: Condvar::new(),
		}
	}

	fn pass(&self) {
		let mut state = self.state.lock();
		state.entered = true;
		self.changed.notify_all();
		while !state.open {
			self.changed.wait(&mut state);
		}
	}

	fn await_entered(&self, timeout: ValueDuration) -> bool {
		let mut state = self.state.lock();
		let deadline = Clock::Real.instant() + timeout;
		while !state.entered {
			let now = Clock::Real.instant();
			if now >= deadline {
				break;
			}
			self.changed.wait_for(&mut state, (&deadline - &now).into());
		}
		state.entered
	}

	fn open(&self) {
		self.state.lock().open = true;
		self.changed.notify_all();
	}
}

struct OpenOnDrop;

impl Drop for OpenOnDrop {
	fn drop(&mut self) {
		// a gate left shut keeps the flow actor blocked, so the database drop would hang instead of failing
		GATE.open();
	}
}

struct Wedged;

impl OperatorMetadata for Wedged {
	const NAME: &'static str = "wedged";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "Blocks in apply until the test opens its gate";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[OperatorColumn {
		name: "id",
		type_constraint: TypeConstraint::of(ValueType::Int32),
		description: "Never emitted",
		dictionary_of: None,
	}];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for Wedged {
	type Kind = NostateKind;
}

impl NostateOperator for Wedged {
	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Wedged)
	}

	fn apply(&mut self, _ctx: &mut impl GuestContext<Nostate>, _change: impl ChangeView) -> Result<(), SdkError> {
		GATE.pass();
		Ok(())
	}
}

#[test]
fn waiting_on_a_flow_wedged_inside_an_operator_fails_fast_naming_the_stall() {
	// the wedge blocks the flow's own actor, so only a check running off that actor can ever report it
	let clock = MockClock::from_millis(0);
	let db = TestDb::builder()
		.test_pool(2)
		.mock_clock(clock.clone())
		.with_flow(|f| f.register_operator::<Wedged>())
		.memory();
	let _open = OpenOnDrop;
	db.admin("create namespace test");
	db.admin("create table test::src { id: int32 }");
	db.admin("create deferred view test::wedged { id: int32 } as { from test::src apply wedged{} }");
	db.command("insert test::src [{ id: 1 }]");
	assert!(
		GATE.await_entered(ValueDuration::from_seconds(10).unwrap()),
		"the flow never reached the wedged operator"
	);

	// the watch must see the flow waiting before a jump counts, so one jump taken too early would never expire
	let ticking = Arc::new(AtomicBool::new(true));
	let ticker = {
		let ticking = Arc::clone(&ticking);
		let clock = clock.clone();
		thread::spawn(move || {
			while ticking.load(Ordering::SeqCst) {
				clock.advance_millis(JUMP.to_std().as_millis() as u64);
				thread::sleep(TICK.to_std());
			}
		})
	};

	let target = db.progress().tx().current().unwrap();
	let started = Clock::Real.instant();
	let result = db.progress().reader().wait_for_flow_caught_up(target, ValueDuration::from_seconds(30).unwrap());
	let elapsed = started.elapsed();
	ticking.store(false, Ordering::SeqCst);
	ticker.join().unwrap();

	let err = result.expect_err("a wedged flow must make the wait an error, never a plain timeout");
	assert!(
		elapsed < ValueDuration::from_seconds(10).unwrap().to_std(),
		"the wait must fail soon after the stall, took {elapsed:?}"
	);
	let message = format!("{err}");
	assert!(
		message.contains("stalled with input pending"),
		"the error must name the stall rather than some other failure, got: {message}"
	);

	// a monitor that only reads health status must see the same wedge the wait just reported
	let status = db.get_all_component_health().remove("flow").expect("the flow subsystem is registered").status;
	let HealthStatus::Degraded {
		description,
	} = &status
	else {
		panic!("a wedged flow must degrade the flow subsystem, got {status:?}");
	};
	assert!(
		description.contains("stalled with input pending"),
		"the degraded status must name the stall, got: {description}"
	);
}
