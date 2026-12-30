// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	env,
	panic::{AssertUnwindSafe, catch_unwind},
	process::{Command, Output},
	sync::{Arc, Mutex},
};

use reifydb_codec::{key::encoded::EncodedKey, row::layout::RowLayout};
use reifydb_flow_async::{operator::HostOperator, transaction::FlowTransaction};
use reifydb_flow_window::timer::Timer;
use reifydb_model::{
	common::{OperatorClass, WindowNeeds, WindowRequirements, WindowSizeDomain},
	interface::{
		catalog::flow::OperatorId,
		change::{BatchPlace, Change, Diff},
		flow::OperatorCapability,
	},
	metrics::heap::OperatorSample,
	operator_with::ApplyWith,
	state::timer::{StateStore, TimerKind},
};
use reifydb_runtime::fatal::disarm;
use reifydb_sdk::{
	error::SdkError,
	flow::{
		operator::{context::Target, timer::Timer as GuestTimer},
		port::{
			CallInfo, DiffDictionaries, EmitDiff, GuestPort, GuestPortClient, HostPort, OperatorDescriptor,
			PortColumn, PortDictionaryOf,
			message::GuestTransport,
			shim::loopback::{GuestLoopback, over_bytes},
		},
	},
};
use reifydb_testing::{
	crash,
	sdk::operator::change::{trigger, trigger_layout},
};
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	value::{Value, constraint::TypeConstraint, value_type::ValueType},
};

use super::PortOperator;
use crate::tests::{Fixture, MINTS, OPERATOR, WIRES, Wire, at, emitted, key, layout, mint_id_type, over_extern_c, pod};

const CHILD: &str = "REIFYDB_FLOW_HOST_CHILD";

type Apply = fn(&mut Scripted, &mut dyn HostPort, CallInfo, &Change, &[DiffDictionaries]) -> Result<(), SdkError>;
type OnTimer = fn(&mut dyn HostPort, CallInfo, GuestTimer<'_>) -> Result<(), SdkError>;

struct Scripted {
	apply: Apply,
	on_timer: OnTimer,
	sample: fn(u64) -> Result<Option<OperatorSample>, SdkError>,
	create: fn() -> Result<(), SdkError>,
	bind: fn() -> Result<(), SdkError>,
	input: Vec<PortColumn>,
	output: Vec<PortColumn>,
	calls: u64,
	seen: Arc<Mutex<Vec<String>>>,
}

impl Default for Scripted {
	fn default() -> Self {
		Self {
			apply: |_, _, _, _, _| Ok(()),
			on_timer: |_, _, _| Ok(()),
			sample: |_| Ok(None),
			create: || Ok(()),
			bind: || Ok(()),
			input: Vec::new(),
			output: Vec::new(),
			calls: 0,
			seen: Arc::default(),
		}
	}
}

impl Scripted {
	fn note(&self, seen: String) {
		self.seen.lock().unwrap().push(seen);
	}
}

impl GuestPort for Scripted {
	fn describe(&mut self) -> Result<OperatorDescriptor, SdkError> {
		Ok(OperatorDescriptor {
			name: "scripted".to_string(),
			version: "0.0.1".to_string(),
			description: String::new(),
			parameters: Vec::new(),
			input: self.input.clone(),
			output: self.output.clone(),
			capabilities: OperatorCapability::STANDARD.to_vec(),
			class: OperatorClass::Unmanaged,
			window: WindowRequirements {
				takes_window: false,
				kinds: &[],
				domain: WindowSizeDomain::Time,
				needs: WindowNeeds::NONE,
			},
		})
	}

	fn create(&mut self, operator: OperatorId, params: &ExtensionParams, _: &ApplyWith) -> Result<(), SdkError> {
		self.note(format!("create {} {}", operator.0, params.name()));
		(self.create)()
	}

	fn bind(&mut self, input: &RowLayout) -> Result<(), SdkError> {
		self.note(format!("bind {}", input.columns()[0].name));
		(self.bind)()
	}

	fn apply(
		&mut self,
		host: &mut impl HostPort,
		info: CallInfo,
		change: &Change,
		dictionaries: &[DiffDictionaries],
	) -> Result<(), SdkError> {
		self.calls += 1;
		(self.apply)(self, host, info, change, dictionaries)
	}

	fn on_timer(
		&mut self,
		host: &mut impl HostPort,
		info: CallInfo,
		timer: GuestTimer<'_>,
	) -> Result<(), SdkError> {
		(self.on_timer)(host, info, timer)
	}

	fn sample(&mut self) -> Result<Option<OperatorSample>, SdkError> {
		(self.sample)(self.calls)
	}
}

fn mounted(wire: Wire, guest: Scripted) -> Result<Box<dyn HostOperator>, ValueError> {
	let params = ExtensionParams::new("params", Default::default());
	let with = ApplyWith::default();
	Ok(match wire {
		Wire::Direct => Box::new(PortOperator::create(guest, OPERATOR, &params, &with)?),
		Wire::Bytes => Box::new(PortOperator::create(over_bytes(guest), OPERATOR, &params, &with)?),
		Wire::ExternC => Box::new(PortOperator::create(over_extern_c(guest), OPERATOR, &params, &with)?),
	})
}

fn bound(wire: Wire, guest: Scripted) -> Box<dyn HostOperator> {
	let mut operator = mounted(wire, guest).unwrap();
	operator.bind_layouts(Some(trigger_layout().unwrap()), None).unwrap();
	operator
}

fn column(name: &str, type_constraint: TypeConstraint, dictionary_of: Option<&str>) -> PortColumn {
	PortColumn {
		name: name.to_string(),
		type_constraint,
		description: String::new(),
		dictionary_of: dictionary_of.map(|column| PortDictionaryOf {
			parameter: None,
			column: Some(column.to_string()),
		}),
	}
}

fn total() -> Vec<PortColumn> {
	vec![column("total", TypeConstraint::of(ValueType::Int64), None)]
}

fn emit(host: &mut dyn HostPort, value: Value) -> Result<(), SdkError> {
	host.emit(EmitDiff {
		target: Target::All,
		diff: Diff::insert(vec![emitted([value], 1)]),
	})
}

fn timer() -> Timer {
	Timer {
		due: at(70),
		kind: TimerKind::Tick,
		key: EncodedKey::new([1, 2]),
	}
}

#[test]
fn an_apply_runs_the_guest_and_answers_what_it_emitted() {
	// Fails when the change, the call info or the emitted rows are lost between host and guest.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		fixture.txn.set_batch_time(Some(at(123)));
		let mut change = trigger();
		change.changed_at = at(55);
		let mut operator = bound(
			wire,
			Scripted {
				output: total(),
				apply: |guest, host, info, change, dictionaries| {
					guest.note(format!("{}", change.row_count()));
					assert_eq!((info.batch_time, dictionaries.len()), (at(123), 1));
					host.state_set(vec![(key(1), pod(1))])?;
					emit(host, Value::Int64(guest.calls as i64))
				},
				..Scripted::default()
			},
		);

		for call in 1..=2 {
			let output = operator.apply(&mut fixture.host(), change.clone()).unwrap();
			assert_eq!(output.changed_at, at(55), "{wire:?}");
			let diffs = output.diffs.iter().cloned().collect::<Vec<_>>();
			let expected = vec![Diff::insert(vec![emitted([Value::Int64(call)], 1)])];
			assert_eq!(diffs, expected, "the guest must keep its state between two calls, {wire:?}");
		}
		assert_eq!(fixture.stored(&key(1)), Some(pod(1)), "{wire:?}");
	}
}

#[test]
fn call_info_says_what_the_host_does_with_groups() {
	// A guest that is told the wrong thing frees group rows twice or never.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		let forgets = fixture.host().state_forgets_groups();
		let seen = Arc::<Mutex<Vec<String>>>::default();
		let guest = Scripted {
			seen: seen.clone(),
			apply: |guest, _, info, _, _| {
				guest.note(format!("forgets {}", info.forgets_groups));
				Ok(())
			},
			..Scripted::default()
		};
		bound(wire, guest).apply(&mut fixture.host(), trigger()).unwrap();
		assert_eq!(seen.lock().unwrap().last(), Some(&format!("forgets {forgets}")), "{wire:?}");
	}
}

#[test]
fn call_info_says_which_batch_of_a_change_the_call_carries() {
	// A guest that takes a batch for a whole change judges the rows of the next batch as late.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		let seen = Arc::<Mutex<Vec<String>>>::default();
		let guest = Scripted {
			seen: seen.clone(),
			apply: |guest, _, info, _, _| {
				guest.note(format!("{} {}", info.continues, info.more));
				Ok(())
			},
			..Scripted::default()
		};
		let mut operator = bound(wire, guest);
		for (continues, more) in [(false, true), (true, true), (true, false), (false, false)] {
			let place = BatchPlace {
				continues,
				more,
			};
			operator.apply(&mut fixture.host().with_batch_place(place), trigger()).unwrap();
			assert_eq!(seen.lock().unwrap().last(), Some(&format!("{continues} {more}")), "{wire:?}");
		}
	}
}

#[test]
fn a_timer_reaches_the_guest_and_a_quiet_one_answers_none() {
	// An empty output instead of none makes the engine push empty changes to every child.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		let mut quiet = bound(wire, Scripted::default());
		assert!(quiet.on_timer(&mut fixture.host(), timer()).unwrap().is_none(), "{wire:?}");

		let mut operator = bound(
			wire,
			Scripted {
				output: total(),
				on_timer: |host, info, timer| {
					assert_eq!(
						(timer.due, timer.kind, timer.key),
						(at(70), TimerKind::Tick, &[1, 2][..])
					);
					assert_eq!(info.batch_time, at(0));
					emit(host, Value::Int64(3))
				},
				..Scripted::default()
			},
		);
		let output = operator.on_timer(&mut fixture.host(), timer()).unwrap().unwrap();
		assert_eq!((output.changed_at, output.diffs.row_count()), (at(70), 1), "{wire:?}");
	}
}

#[test]
fn the_operator_answers_from_the_descriptor_of_its_guest() {
	for wire in WIRES {
		let operator = mounted(
			wire,
			Scripted {
				output: vec![
					column("total", TypeConstraint::optional_of(ValueType::Int64), None),
					column("mint", TypeConstraint::of(mint_id_type()), Some("source")),
				],
				sample: |calls| {
					assert_eq!(calls, 0);
					Ok(Some(OperatorSample::default()))
				},
				..Scripted::default()
			},
		)
		.unwrap();
		assert_eq!(operator.id(), OPERATOR);
		assert_eq!(operator.capabilities(), OperatorCapability::STANDARD);
		assert_eq!(
			operator.output_layout().unwrap(),
			Some(layout(&[("total", ValueType::Int64, true, None), ("mint", mint_id_type(), false, None)]))
		);
		assert_eq!(operator.output_dictionaries(), vec![("mint".to_string(), "source".to_string())]);
		assert_eq!(operator.sample(), Some(OperatorSample::default()), "{wire:?}");
		assert_eq!(mounted(wire, Scripted::default()).unwrap().output_layout().unwrap(), None);
	}
}

#[test]
fn a_failed_create_or_bind_is_an_ordinary_error() {
	// Registration errors belong to the statement that caused them, they must not take the server down.
	for wire in WIRES {
		let failed = mounted(
			wire,
			Scripted {
				create: || Err(SdkError::Configuration("no such pair".to_string())),
				..Scripted::default()
			},
		);
		let failure = failed.err().expect("a failed create must fail the mount").to_string();
		assert!(failure.contains("no such pair"), "over {wire:?}: {failure}");

		let mut operator = mounted(
			wire,
			Scripted {
				bind: || Err(SdkError::InvalidInput("no such column".to_string())),
				..Scripted::default()
			},
		)
		.unwrap();
		let failure = operator.bind_layouts(Some(trigger_layout().unwrap()), None).unwrap_err().to_string();
		assert!(failure.contains("no such column"), "over {wire:?}: {failure}");
	}
}

#[test]
fn an_optional_input_for_a_required_column_is_refused_before_the_guest_binds() {
	// The guest would read a none as if it could not happen.
	for wire in WIRES {
		let seen = Arc::<Mutex<Vec<String>>>::default();
		let mut operator = mounted(
			wire,
			Scripted {
				input: total(),
				seen: seen.clone(),
				..Scripted::default()
			},
		)
		.unwrap();
		let optional = layout(&[("total", ValueType::Int64, true, None)]);
		let failure = operator.bind_layouts(Some(optional), None).unwrap_err().to_string();
		assert!(
			failure.contains(
				"scripted receives total with optional true but declares total with optional false"
			),
			"over {wire:?}: {failure}"
		);
		assert_eq!(*seen.lock().unwrap(), vec!["create 7 params"], "{wire:?}");
		operator.bind_layouts(Some(layout(&[("total", ValueType::Int64, false, None)])), None).unwrap();
		assert_eq!(*seen.lock().unwrap(), vec!["create 7 params", "bind total"], "{wire:?}");
	}
}

#[test]
fn rows_without_a_bound_input_layout_never_reach_the_guest() {
	for wire in WIRES {
		let mut fixture = Fixture::new();
		let seen = Arc::<Mutex<Vec<String>>>::default();
		let mut operator = mounted(
			wire,
			Scripted {
				seen: seen.clone(),
				apply: |guest, _, _, _, _| {
					guest.note("apply".to_string());
					Ok(())
				},
				..Scripted::default()
			},
		)
		.unwrap();
		let failure = operator.apply(&mut fixture.host(), trigger()).unwrap_err().to_string();
		assert!(failure.contains("has no input layout"), "over {wire:?}: {failure}");
		assert_eq!(seen.lock().unwrap().len(), 1, "{wire:?}");

		let mut empty = trigger();
		empty.diffs.clear();
		operator.apply(&mut fixture.host(), empty).unwrap();
		assert_eq!(seen.lock().unwrap().last().unwrap(), "apply", "an empty change still runs, {wire:?}");
	}
}

#[test]
fn a_host_failure_the_guest_ignores_fails_the_call_as_an_ordinary_error() {
	// A swallowed refusal keeps the operator running on state it never wrote.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		let mut operator = bound(
			wire,
			Scripted {
				output: total(),
				apply: |_, host, _, _, _| {
					host.arm_timer(at(1), TimerKind::ForgetPass, &EncodedKey::new([])).unwrap_err();
					emit(host, Value::Int64(1))
				},
				on_timer: |host, _, _| {
					host.state_target(OperatorId(99)).unwrap_err();
					Ok(())
				},
				..Scripted::default()
			},
		);
		let applied = operator.apply(&mut fixture.host(), trigger()).expect_err("the apply must fail");
		assert_eq!(applied.0.code, "FLOW_074", "{wire:?}");
		let fired = operator.on_timer(&mut fixture.host(), timer()).expect_err("the timer must fail");
		assert!(fired.to_string().contains("operator 99"), "over {wire:?}: {fired}");
	}
}

#[test]
fn emitted_rows_are_checked_against_the_declared_and_the_bound_output() {
	// Without the declared check a hostile row reaches the sink, without the bound one its dictionary is unknown.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		fixture.dictionary(&[Value::utf8("usdc")]);
		let wrong = |output| Scripted {
			output,
			apply: |_, host, _, _, _| emit(host, Value::Uint64(1)),
			..Scripted::default()
		};
		let failure = bound(wire, wrong(total())).apply(&mut fixture.host(), trigger()).unwrap_err();
		assert!(failure.to_string().contains("scripted emits total of Uint64"), "over {wire:?}: {failure}");

		let mut inherits = mounted(wire, wrong(Vec::new())).unwrap();
		let inherited = layout(&[("mint", mint_id_type(), false, Some(MINTS))]);
		inherits.bind_layouts(Some(trigger_layout().unwrap()), Some(inherited)).unwrap();
		let failure = inherits.apply(&mut fixture.host(), trigger()).unwrap_err();
		assert!(failure.to_string().contains("scripted emits mint of Uint64"), "over {wire:?}: {failure}");
	}
}

#[test]
fn a_declaration_mismatch_the_guest_answers_is_an_ordinary_error() {
	// A wrong declaration is a mistake in the view, stopping the process for it would take every other flow down.
	for wire in WIRES {
		let mut fixture = Fixture::new();
		let mut operator = bound(
			wire,
			Scripted {
				apply: |_, _, _, _, _| Err(SdkError::DeclarationMismatch("apply differs".to_string())),
				on_timer: |_, _, _| Err(SdkError::DeclarationMismatch("timer differs".to_string())),
				..Scripted::default()
			},
		);
		let applied = operator.apply(&mut fixture.host(), trigger()).expect_err("the apply must fail");
		assert_eq!(
			(applied.0.code.as_str(), applied.0.message.as_str()),
			("FLOW_100", "apply differs"),
			"{wire:?}"
		);
		let fired = operator.on_timer(&mut fixture.host(), timer()).expect_err("the timer must fail");
		assert_eq!(
			(fired.0.code.as_str(), fired.0.message.as_str()),
			("FLOW_100", "timer differs"),
			"{wire:?}"
		);
	}
}

#[test]
fn an_in_process_guest_reads_the_row_bytes_of_the_host() {
	// A copy per batch on the way to an in-process guest is the cost the typed port exists to avoid.
	let change = trigger();
	let row = &change.diffs[0].post().unwrap()[0];
	let expected = format!("{:?} {:?}", row.bases()[0].bytes().as_ref().as_ptr(), row.overlay().as_ptr());
	let seen = Arc::<Mutex<Vec<String>>>::default();
	let guest = Scripted {
		seen: seen.clone(),
		apply: |guest, _, _, change, _| {
			let row = &change.diffs[0].post().unwrap()[0];
			guest.note(format!(
				"{:?} {:?}",
				row.bases()[0].bytes().as_ref().as_ptr(),
				row.overlay().as_ptr()
			));
			Ok(())
		},
		..Scripted::default()
	};
	bound(Wire::Direct, guest).apply(&mut Fixture::new().host(), change).unwrap();
	assert_eq!(seen.lock().unwrap().last(), Some(&expected));
}

#[test]
fn a_guest_lives_exactly_as_long_as_its_operator() {
	// A guest that outlives its operator leaks its state, one that dies early loses it between two applies.
	for wire in WIRES {
		let held = Arc::<Mutex<Vec<String>>>::default();
		let mut fixture = Fixture::new();
		let mut operator = bound(
			wire,
			Scripted {
				seen: held.clone(),
				..Scripted::default()
			},
		);
		operator.apply(&mut fixture.host(), trigger()).unwrap();
		operator.apply(&mut fixture.host(), trigger()).unwrap();
		assert_eq!(Arc::strong_count(&held), 2, "{wire:?}");
		drop(operator);
		assert_eq!(Arc::strong_count(&held), 1, "{wire:?}");
	}
}

#[test]
fn the_host_answers_only_while_an_apply_or_a_timer_runs() {
	// A host call outside those two would reach a transaction that is not the one of the batch, or none at all.
	struct Poking(GuestLoopback<Scripted>, Arc<Mutex<Vec<bool>>>);

	impl GuestTransport for Poking {
		fn call(&mut self, back: &mut impl HostPort, message: &[u8]) -> Result<Vec<u8>, SdkError> {
			self.1.lock().unwrap().push(back.flow_watermark().is_ok());
			self.0.call(back, message)
		}
	}

	let answered = Arc::<Mutex<Vec<bool>>>::default();
	let guest = GuestPortClient {
		transport: Poking(GuestLoopback(Scripted::default()), answered.clone()),
	};
	let params = ExtensionParams::new("params", Default::default());
	let mut fixture = Fixture::new();
	let mut operator = PortOperator::create(guest, OPERATOR, &params, &ApplyWith::default()).unwrap();
	operator.bind_layouts(Some(trigger_layout().unwrap()), None).unwrap();
	operator.sample();
	assert_eq!(*answered.lock().unwrap(), [false; 4], "describe, create, bind and sample have no host");
	operator.apply(&mut fixture.host(), trigger()).unwrap();
	operator.on_timer(&mut fixture.host(), timer()).unwrap();
	assert_eq!(answered.lock().unwrap()[4..], [true; 2], "apply and on_timer have one");
}

fn in_child(test: &str, case: &str) -> Output {
	crash::run_child(
		Command::new(env::current_exe().unwrap())
			.args(["--exact", &format!("operator::tests::{test}"), "--nocapture"])
			.env(CHILD, case),
	)
}

fn failing(stage: &str, fail: fn() -> Result<(), SdkError>) -> Scripted {
	static FAIL: Mutex<fn() -> Result<(), SdkError>> = Mutex::new(|| Ok(()));
	*FAIL.lock().unwrap() = fail;
	fn now() -> Result<(), SdkError> {
		let fail = *FAIL.lock().unwrap();
		fail()
	}
	let mut guest = Scripted::default();
	match stage {
		"apply" => {
			guest.apply = |_, host, _, _, _| {
				host.state_target(OperatorId(99)).unwrap_err();
				now()
			}
		}
		"on_timer" => guest.on_timer = |_, _, _| now(),
		"sample" => guest.sample = |_| now().map(|()| None),
		stage => panic!("no stage {stage}"),
	}
	guest
}

fn run(stage: &str, operator: &mut dyn HostOperator) {
	let mut fixture = Fixture::new();
	match stage {
		"apply" => drop(operator.apply(&mut fixture.host(), trigger())),
		"on_timer" => drop(operator.on_timer(&mut fixture.host(), timer())),
		"sample" => drop(operator.sample()),
		stage => panic!("no stage {stage}"),
	}
}

#[test]
fn a_guest_panic_unwinds_when_fatal_is_not_armed() {
	// Embedders that disarm fatal catch panics themselves; an abort would take their process down.
	if env::var(CHILD).is_ok() {
		disarm();
		let mut operator = bound(Wire::Direct, failing("on_timer", || panic!("guest fell over")));
		let caught = catch_unwind(AssertUnwindSafe(|| run("on_timer", &mut *operator)));
		let payload = caught.expect_err("the panic must reach the caller");
		assert_eq!(payload.downcast_ref::<&str>(), Some(&"guest fell over"));
		println!("the caller caught the panic");
		return;
	}
	let output = in_child("a_guest_panic_unwinds_when_fatal_is_not_armed", "disarmed");
	let said = String::from_utf8_lossy(&output.stdout);
	assert!(output.status.success() && said.contains("the caller caught the panic"), "{output:?}");
}

mod slow_tests {
	use super::*;

	#[test]
	fn a_guest_error_or_panic_in_any_stage_stops_the_process_and_names_the_operator() {
		// An error that comes back as a result keeps a broken guest running; it must abort and say who failed
		// where.
		type Fail = (&'static str, fn() -> Result<(), SdkError>);
		let fails: [Fail; 2] = [
			("error", || Err(SdkError::Other("guest gave up".to_string()))),
			("panic", || panic!("guest fell over")),
		];
		let stages = ["apply", "on_timer", "sample"];
		if let Ok(case) = env::var(CHILD) {
			let [stage, kind, wire] = case.split(' ').collect::<Vec<_>>()[..] else {
				panic!("no case {case}");
			};
			let fail = fails.iter().find(|(name, _)| *name == kind).unwrap().1;
			let wire = WIRES.into_iter().find(|known| format!("{known:?}") == wire).unwrap();
			run(stage, &mut *bound(wire, failing(stage, fail)));
			println!("the call returned");
			return;
		}
		for stage in stages {
			for (kind, _) in fails {
				for wire in WIRES {
					let case = format!("{stage} {kind} {wire:?}");
					let output = in_child(
						"slow_tests::a_guest_error_or_panic_in_any_stage_stops_the_process_and_names_the_operator",
						&case,
					);
					let said = String::from_utf8_lossy(&output.stderr);
					assert!(!output.status.success(), "{case} must stop the process: {said}");
					assert!(
						!String::from_utf8_lossy(&output.stdout).contains("the call returned"),
						"{case}"
					);
					let (kind, reason) = match kind {
						"error" => ("unexpected error", "guest gave up"),
						kind => (kind, "guest fell over"),
					};
					let field = |key: &str, value: &str| {
						said.lines().any(|line| {
							line.strip_prefix(key).is_some_and(|rest| rest.trim() == value)
						})
					};
					assert!(said.contains(reason), "{case} must report the reason: {said}");
					for (key, value) in [
						("kind:", kind),
						("component:", "flow operator"),
						("operator:", "7"),
						("stage:", stage),
					] {
						assert!(field(key, value), "{case} must report {key} {value}: {said}");
					}
					assert_eq!(
						said.contains("host error"),
						(stage, reason) == ("apply", "guest gave up"),
						"{case} must report the host failure behind an error: {said}"
					);
				}
			}
		}
	}
}
