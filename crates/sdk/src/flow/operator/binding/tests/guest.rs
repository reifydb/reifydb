// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, num::NonZeroUsize};

use reifydb_codec::row::{layout::RowLayout, shape::RowShapeField};
use reifydb_model::{
	common::{OnEmpty, OperatorClass, WindowKind, WindowSize},
	flow::parameter::{DeclaredParameter, ParameterKind},
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	metrics::heap::OperatorSample,
	operator_with::{ApplyWith, MemberWith, Windows, WithSpan},
	state::timer::TimerKind,
};
use reifydb_testing::sdk::builders::{TestChangeBuilder, TestOperatorRowBuilder, operator_layout};
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	factory::time::millis,
	value::{
		Value,
		constraint::TypeConstraint,
		datetime::DateTime,
		dictionary::DictionaryEntryId,
		value_type::{ValueType, scalar::ScalarType},
	},
};

use super::{NODE, host::MemoryHost, info, page, text};
use crate::{
	error::SdkError,
	flow::{
		operator::{
			ManagedMount, MountedOperator, NostateMount, NostateOperator, OperatorMetadata, UnmanagedMount,
			binding::OperatorGuest,
			column::operator::OperatorColumn,
			context::{GuestContext, Nostate, Target},
			parameter::OperatorParameter,
			sample::{Bars, CarriedBars, Counter, Latest, NAMES, Rename, RollingBars, Sides, TopRows, at},
			timer::Timer,
			view::ChangeView,
			windowed::{
				row::{Carry, RowDriver},
				top_k::TopKDriver,
			},
		},
		port::{
			CallInfo, DiffDictionaries, GuestPort, OperatorDescriptor,
			shim::{Shim, in_process::InProcess, loopback::Loopback},
		},
	},
};

const STREAM: &[Step] = &[
	Step::Rows(&[(1, "btc", 2.0, 10), (2, "eth", 3.0, 20), (3, "btc", 5.0, 30)]),
	Step::Rows(&[(4, "btc", 7.0, 90), (5, "eth", 11.0, 110)]),
	Step::Watermark(160),
	Step::Rows(&[(6, "btc", 13.0, 210), (7, "sol", 1.0, 215)]),
	Step::Watermark(1_000),
];

enum Step {
	Rows(&'static [(u64, &'static str, f64, i64)]),
	Watermark(i64),
}

#[derive(Debug, PartialEq)]
struct Outcome {
	descriptor: OperatorDescriptor,
	results: Vec<Result<(), String>>,
	sample: Option<OperatorSample>,
	emitted: Vec<String>,
}

fn params() -> ExtensionParams {
	ExtensionParams::new("guest", HashMap::new())
}

fn fields() -> Vec<RowShapeField> {
	vec![RowShapeField::of("name", ValueType::Utf8), RowShapeField::of("price", ValueType::Float64)]
}

fn layout() -> RowLayout {
	operator_layout(fields()).unwrap()
}

fn change(rows: &[(u64, &str, f64, i64)]) -> Change {
	rows.iter()
		.fold(TestChangeBuilder::new(), |change, (number, name, price, time)| {
			change.insert(TestOperatorRowBuilder::new(*number)
				.with_values(vec![Value::utf8(*name), Value::float64(*price)])
				.with_fields(fields())
				.with_time(at(*time))
				.build())
		})
		.build()
}

fn plain_sides(change: &Change) -> Vec<DiffDictionaries> {
	let sides = |_| DiffDictionaries {
		pre: HashMap::new(),
		post: HashMap::new(),
	};
	change.diffs.iter().map(sides).collect()
}

fn called(batch_time: DateTime, forgets_groups: bool) -> CallInfo {
	CallInfo {
		batch_time,
		forgets_groups,
		continues: false,
		more: false,
	}
}

fn drive(
	mut guest: impl GuestPort,
	host: &mut MemoryHost,
	with: &ApplyWith,
	steps: &[Step],
	forgets_groups: bool,
) -> Outcome {
	let descriptor = guest.describe().unwrap();
	guest.create(NODE, &params(), with).unwrap();
	guest.bind(&layout()).unwrap();
	let mut results = Vec::new();
	for step in steps {
		match step {
			Step::Rows(rows) => {
				let change = change(rows);
				let info = called(at(rows[0].3), forgets_groups);
				results.push(guest.apply(host, info, &change, &plain_sides(&change)));
			}
			Step::Watermark(watermark) => {
				while let Some((due, kind, key)) = host.pop_due(at(*watermark)) {
					let timer = Timer {
						due,
						kind,
						key: &key,
					};
					results.push(guest.on_timer(host, called(due, forgets_groups), timer));
					assert!(results.len() < 100, "the timers never drain");
				}
			}
		}
	}
	Outcome {
		descriptor,
		results: results.into_iter().map(|result| result.map_err(|error| error.to_string())).collect(),
		sample: guest.sample().unwrap(),
		emitted: host.emitted.iter().map(|diff| format!("{diff:?}")).collect(),
	}
}

fn loopback(page: NonZeroUsize) -> Loopback {
	Loopback {
		page,
	}
}

fn same_everywhere<M>(with: &ApplyWith, steps: &[Step], forgets_groups: bool) -> (Outcome, MemoryHost)
where
	M: MountedOperator + OperatorMetadata + 'static,
{
	let mut host = MemoryHost::new(NODE);
	let outcome = drive(InProcess.guest::<M>(), &mut host, with, steps, forgets_groups);
	assert_eq!(outcome.results, vec![Ok(()); outcome.results.len()]);
	for size in [1, 2, usize::MAX] {
		let mut direct_host = MemoryHost::new(NODE);
		let guest = OperatorGuest::<M>::new(page(size));
		let direct = drive(guest, &mut direct_host, with, steps, forgets_groups);
		let mut bytes_host = MemoryHost::new(NODE);
		let bytes = drive(loopback(page(size)).guest::<M>(), &mut bytes_host, with, steps, forgets_groups);
		assert_eq!(direct, outcome, "direct, page {size}");
		assert_eq!(bytes, outcome, "through bytes, page {size}");
		assert_eq!(bytes_host.calls, direct_host.calls, "the host calls through bytes, page {size}");
		assert_eq!(bytes_host.armed, direct_host.armed);
	}
	(outcome, host)
}

fn cells(host: &MemoryHost) -> Vec<(Target, &'static str, Vec<Value>)> {
	let mut cells = Vec::new();
	for emitted in &host.emitted {
		let kind = match (emitted.diff.pre(), emitted.diff.post()) {
			(Some(_), Some(_)) => "update",
			(None, Some(_)) => "insert",
			_ => "remove",
		};
		for row in emitted.diff.post().or(emitted.diff.pre()).unwrap().iter() {
			cells.push((emitted.target, kind, row.overlay()[..row.overlay().len() - 2].to_vec()));
		}
	}
	cells
}

fn forget(span: u64) -> ApplyWith {
	ApplyWith {
		forget: Some(millis(span)),
		..ApplyWith::default()
	}
}

fn windowed(kind: WindowKind) -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(kind, None),
		drop: Some(WithSpan::Duration(millis(50))),
		forget: None,
	}
}

fn tumbling() -> WindowKind {
	WindowKind::Tumbling {
		size: WindowSize::Duration(millis(100)),
	}
}

fn rolling() -> WindowKind {
	WindowKind::Rolling {
		size: WindowSize::Duration(millis(100)),
		lag: None,
		pane: Some(millis(20)),
		on_empty: OnEmpty::Remove,
	}
}

fn counted(name: &str, count: u64) -> Vec<Value> {
	vec![Value::utf8(name), Value::Uint64(count)]
}

#[test]
fn a_managed_guest_behaves_the_same_direct_and_through_bytes() {
	let steps = [Step::Rows(&[(1, "btc", 2.0, 10), (2, "eth", 3.0, 10), (3, "btc", 5.0, 10)]), Step::Watermark(20)];
	let (outcome, host) = same_everywhere::<ManagedMount<Counter>>(&forget(1_000), &steps, false);
	assert_eq!(
		cells(&host),
		[
			(Target::All, "insert", counted("btc", 1)),
			(Target::All, "insert", counted("eth", 1)),
			(Target::All, "update", counted("btc", 2)),
			(Target::All, "remove", counted("btc", 2)),
			(Target::All, "remove", counted("eth", 1)),
		]
	);
	assert_eq!(outcome.sample.unwrap().drops.refused_session_rows, Some(703), "state must live across calls");
	assert_eq!(outcome.descriptor.class, OperatorClass::Managed);
}

#[test]
fn an_unmanaged_guest_behaves_the_same_direct_and_through_bytes() {
	let steps = [Step::Rows(&[(1, "btc", 2.0, 10), (2, "eth", 3.0, 20)]), Step::Rows(&[(3, "btc", 5.0, 30)])];
	let (outcome, host) = same_everywhere::<UnmanagedMount<Latest>>(&ApplyWith::default(), &steps, false);
	assert_eq!(
		cells(&host),
		[
			(Target::All, "insert", counted("btc", 0)),
			(Target::All, "insert", counted("eth", 0)),
			(Target::All, "insert", counted("btc", 1)),
		]
	);
	assert_eq!(outcome.descriptor.class, OperatorClass::Unmanaged);
	assert_eq!(outcome.sample, None);
}

#[test]
fn a_nostate_guest_behaves_the_same_direct_and_through_bytes() {
	let steps = [Step::Rows(&[(1, "btc", 2.0, 10), (2, "btc", 3.0, 20)])];
	let (outcome, host) = same_everywhere::<NostateMount<Rename>>(&ApplyWith::default(), &steps, false);
	assert_eq!(
		cells(&host),
		[(Target::Member(1), "insert", counted("BTC", 0)), (Target::Member(1), "insert", counted("BTC", 1)),]
	);
	assert_eq!(outcome.descriptor.class, OperatorClass::Nostate);
}

fn bar(name: &str, start: u64, total: f64, carried: f64) -> Vec<Value> {
	vec![Value::utf8(name), Value::Uint64(start), Value::float64(total), Value::float64(carried)]
}

fn order(millis: i64) -> u64 {
	at(millis).to_order()
}

fn holds(host: &MemoryHost, target: Target, wanted: Vec<Value>) {
	let cells = cells(host);
	let found = cells.iter().any(|(at, _, row)| *at == target && *row == wanted);
	assert!(found, "{target:?} must emit {wanted:?}, got {cells:?}");
}

#[test]
fn a_row_window_guest_behaves_the_same_direct_and_through_bytes() {
	for forgets_groups in [false, true] {
		let with = windowed(tumbling());
		let (outcome, host) = same_everywhere::<RowDriver<Bars>>(&with, STREAM, forgets_groups);
		holds(&host, Target::All, bar("btc", order(0), 14.0, 0.0));
		holds(&host, Target::All, bar("eth", order(100), 11.0, 0.0));
		assert_eq!(host.called("forget_groups_at_flush") > 0, forgets_groups);
		assert!(host.called("operator_queue_pop") > 0, "the seal must run on the queue of the port");
		assert_eq!(outcome.descriptor.class, OperatorClass::Windowed);
		assert_eq!(outcome.descriptor.window, <RowDriver<Bars> as MountedOperator>::WINDOW);
	}
}

#[test]
fn a_rolling_window_guest_behaves_the_same_direct_and_through_bytes() {
	let (_, host) = same_everywhere::<RowDriver<RollingBars>>(&windowed(rolling()), STREAM, false);
	holds(&host, Target::All, bar("btc", 0, 14.0, 0.0));
	assert!(cells(&host).iter().any(|(_, kind, _)| *kind == "remove"), "an empty rolling window must be removed");
}

#[test]
fn a_member_window_guest_keeps_one_state_and_one_target_per_member() {
	let member = |state, size| MemberWith {
		state: OperatorId(state),
		window: WindowKind::Tumbling {
			size: WindowSize::Duration(millis(size)),
		},
		immutable: None,
	};
	let with = ApplyWith {
		windows: Windows::Members(vec![member(71, 100), member(72, 200)]),
		drop: Some(WithSpan::Duration(millis(50))),
		forget: None,
	};
	let (_, host) = same_everywhere::<RowDriver<Bars>>(&with, STREAM, false);
	holds(&host, Target::Member(0), bar("eth", order(100), 11.0, 0.0));
	holds(&host, Target::Member(1), bar("eth", order(0), 14.0, 0.0));
	for state in [71, 72] {
		assert!(host.calls.contains(&format!("state_target {:?}", OperatorId(state))));
	}
}

#[test]
fn a_carry_window_guest_behaves_the_same_direct_and_through_bytes() {
	let with = windowed(tumbling());
	let steps = [
		Step::Rows(&[(1, "btc", 2.0, 10), (2, "btc", 5.0, 30)]),
		Step::Rows(&[(3, "btc", 7.0, 110)]),
		Step::Watermark(400),
	];
	let (_, host) = same_everywhere::<RowDriver<CarriedBars, Carry>>(&with, &steps, false);
	holds(&host, Target::All, bar("btc", order(100), 7.0, 5.0));
}

#[test]
fn a_top_k_guest_behaves_the_same_direct_and_through_bytes() {
	let (_, host) = same_everywhere::<TopKDriver<TopRows>>(&windowed(rolling()), STREAM, false);
	holds(&host, Target::All, bar("btc", 0, 7.0, 0.0));
	holds(&host, Target::All, bar("btc", 1, 5.0, 0.0));
	assert!(cells(&host).iter().any(|(_, kind, _)| *kind == "remove"), "an aged out rank must be removed");
}

fn range_calls(guest: impl GuestPort) -> usize {
	let mut host = MemoryHost::new(NODE);
	drive(guest, &mut host, &windowed(rolling()), STREAM, false);
	host.called("state_range")
}

#[test]
fn a_shim_reads_ranges_in_pages_of_its_own_size() {
	// a paged in-process shim pays extra seeks that no output shows, a one-page loopback leaves the pages untested
	type Rolling = RowDriver<RollingBars>;
	let whole = range_calls(OperatorGuest::<Rolling>::new(NonZeroUsize::MAX));
	let single = range_calls(OperatorGuest::<Rolling>::new(page(1)));
	assert!(single > whole, "the stream must read a range of more than one row");
	assert_eq!(range_calls(InProcess.guest::<Rolling>()), whole);
	assert_eq!(range_calls(loopback(page(1)).guest::<Rolling>()), single);
	assert_eq!((InProcess.page(), loopback(page(1)).page()), (NonZeroUsize::MAX, page(1)));
}

type Counting = OperatorGuest<ManagedMount<Counter>>;

#[test]
fn describe_names_everything_the_operator_declares_before_create() {
	let described = Counting::new(page(1)).describe().unwrap();
	assert_eq!(described.name, "counter");
	assert_eq!(described.version, "1.2.3");
	assert_eq!(described.description, "a guest of the binding tests");
	assert_eq!(described.input.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(), ["name", "price"]);
	assert_eq!(described.input[1].type_constraint, TypeConstraint::of(ValueType::Float64));
	assert_eq!(described.output.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(), ["name", "count"]);
	assert_eq!(described.capabilities, OperatorCapability::STANDARD);
}

#[test]
fn a_call_before_create_and_a_second_create_are_errors() {
	let mut guest = Counting::new(page(1));
	let mut host = MemoryHost::new(NODE);
	let change = change(&[(1, "btc", 2.0, 10)]);
	let timer = Timer {
		due: at(1),
		kind: TimerKind::Tick,
		key: b"btc",
	};
	guest.bind(&layout()).unwrap();
	assert_eq!(
		text(guest.apply(&mut host, info(), &change, &plain_sides(&change))),
		"counter was called for apply before create"
	);
	assert_eq!(text(guest.on_timer(&mut host, info(), timer)), "counter was called for on_timer before create");
	assert_eq!(text(guest.sample()), "counter was called for sample before create");

	guest.create(NODE, &params(), &forget(1)).unwrap();
	assert_eq!(
		text(guest.create(OperatorId(8), &params(), &forget(1))),
		"counter already runs as operator 7, it cannot be created again as operator 8"
	);
	assert_eq!(
		guest.sample().unwrap().unwrap().drops.refused_session_rows,
		Some(700),
		"the first instance must stay"
	);
}

fn refused_create(mut guest: impl GuestPort) -> [ValueError; 2] {
	let refusing = ExtensionParams::new("rename", HashMap::from([("refuse".to_string(), Value::Uint8(3))]));
	let own = guest.create(NODE, &refusing, &ApplyWith::default()).unwrap_err();
	let class = guest.create(NODE, &params(), &forget(1)).unwrap_err();
	guest.create(NODE, &params(), &ApplyWith::default()).unwrap();
	[own.into(), class.into()]
}

#[test]
fn a_failed_create_returns_its_error_and_leaves_nothing_behind() {
	let direct = refused_create(OperatorGuest::<NostateMount<Rename>>::new(page(1)));
	let bytes = refused_create(loopback(page(1)).guest::<NostateMount<Rename>>());
	assert!(direct[0].0.message.contains("Configuration error: rename refuses Uint8(3)"), "{}", direct[0]);
	for (direct, bytes) in direct.iter().zip(&bytes) {
		assert_eq!((&direct.0.code, &direct.0.message), (&bytes.0.code, &bytes.0.message));
	}
}

#[test]
fn bind_refuses_an_optional_column_the_operator_declares_as_required() {
	let optional =
		operator_layout(vec![RowShapeField::new("price", TypeConstraint::optional_of(ValueType::Float64))]);
	let refused = Counting::new(page(1)).bind(&optional.unwrap());
	assert!(matches!(refused, Err(SdkError::DeclarationMismatch(_))));
	assert_eq!(text(refused), "counter receives price with optional true but declares price with optional false");
}

#[test]
fn rows_without_a_layout_or_without_their_dictionary_values_are_an_error() {
	let mut guest = Counting::new(page(1));
	let mut host = MemoryHost::new(NODE);
	guest.create(NODE, &params(), &forget(1)).unwrap();
	let change = change(&[(1, "btc", 2.0, 10)]);
	let sides = plain_sides(&change);
	guest.apply(&mut host, info(), &TestChangeBuilder::new().build(), &[]).unwrap();
	assert_eq!(text(guest.apply(&mut host, info(), &change, &sides)), "mounted operator 7 has no input layout");
	guest.bind(&layout()).unwrap();
	assert_eq!(
		text(guest.apply(&mut host, info(), &change, &[])),
		"Invalid input: a change of 1 diffs arrived with dictionary values for 0"
	);
	assert!(host.calls.is_empty());
}

#[test]
fn an_error_of_the_operator_ends_the_call_the_same_way_on_both_paths() {
	let timer = || Timer {
		due: at(1),
		kind: TimerKind::Tick,
		key: b"nobody",
	};
	let mut direct = Counting::new(page(1));
	let mut bytes = loopback(page(1)).guest::<ManagedMount<Counter>>();
	direct.create(NODE, &params(), &forget(1)).unwrap();
	bytes.create(NODE, &params(), &forget(1)).unwrap();
	let direct: ValueError = direct.on_timer(&mut MemoryHost::new(NODE), info(), timer()).unwrap_err().into();
	let bytes: ValueError = bytes.on_timer(&mut MemoryHost::new(NODE), info(), timer()).unwrap_err().into();
	assert!(direct.0.message.contains("State error: nobody was never counted"), "{direct}");
	assert_eq!((direct.0.code, direct.0.message), (bytes.0.code, bytes.0.message));
}

#[test]
fn a_dictionary_column_reads_each_side_through_the_values_sent_for_it() {
	// both sides hold the same id, so swapped or shared values show the wrong name
	let id = DictionaryEntryId::U32(4);
	let decoded = ScalarType::Utf8;
	let fields = || vec![RowShapeField::new("name", TypeConstraint::dictionary(NAMES, ValueType::Uint32, decoded))];
	let row = || {
		TestOperatorRowBuilder::new(1)
			.with_values(vec![Value::dictionary_id(id, decoded)])
			.with_fields(fields())
			.build()
	};
	let change = TestChangeBuilder::new().update(row(), row()).build();
	let named = |name: &str| HashMap::from([(0, HashMap::from([(id, Value::utf8(name))]))]);
	let sides = [DiffDictionaries {
		pre: named("before"),
		post: named("after"),
	}];
	let bound = operator_layout(fields()).unwrap();
	assert_sides(OperatorGuest::<NostateMount<Sides>>::new(page(1)), &bound, &change, &sides);
	assert_sides(loopback(page(1)).guest::<NostateMount<Sides>>(), &bound, &change, &sides);
}

fn assert_sides(mut guest: impl GuestPort, layout: &RowLayout, change: &Change, sides: &[DiffDictionaries]) {
	let mut host = MemoryHost::new(NODE);
	guest.create(NODE, &params(), &ApplyWith::default()).unwrap();
	guest.bind(layout).unwrap();
	guest.apply(&mut host, info(), change, sides).unwrap();
	assert_eq!(
		cells(&host),
		[(Target::All, "insert", counted("before", 0)), (Target::All, "insert", counted("after", 1))]
	);
}

struct Reads;

impl OperatorMetadata for Reads {
	const NAME: &'static str = "reads";
	const VERSION: &'static str = "1";
	const DESCRIPTION: &'static str = "reads one parameter it declares and one it does not";
	const PARAMETERS: &'static [OperatorParameter] = &[OperatorParameter {
		name: "price",
		kind: ParameterKind::List(&ParameterKind::Column),
		required: true,
		description: "declared",
	}];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl NostateOperator for Reads {
	fn create(_: OperatorId, params: &ExtensionParams, _: &ApplyWith) -> Result<Self, SdkError> {
		params.str("price")?;
		params.str("min_change")?;
		Ok(Self)
	}

	fn apply(&mut self, _: &mut impl GuestContext<Nostate>, _: impl ChangeView) -> Result<(), SdkError> {
		Ok(())
	}
}

fn describes_and_refuses(mut guest: impl GuestPort) {
	let declared: Vec<DeclaredParameter> = Reads::PARAMETERS.iter().map(DeclaredParameter::from).collect();
	assert_eq!(guest.describe().unwrap().parameters, declared);
	let error = text(guest.create(NODE, &params(), &ApplyWith::default()));
	assert!(error.contains("reads the param 'min_change'"), "{error}");
}

#[test]
fn every_wire_tells_the_parameters_and_refuses_an_undeclared_read() {
	// The declaration lives with the guest, a check on the host side alone would miss reads behind a wire.
	describes_and_refuses(InProcess.guest::<NostateMount<Reads>>());
	describes_and_refuses(loopback(page(1)).guest::<NostateMount<Reads>>());
}
