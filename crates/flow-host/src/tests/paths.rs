// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	env::var,
	fs::{read_to_string, write},
	num::NonZeroUsize,
	path::PathBuf,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, operator::state::OperatorState, shape::RowShapeField},
};
use reifydb_flow_async::{
	operator::{
		BoxedHostOperator, HostOperator,
		apply::{ApplyOperator, output_layout_of},
		host::TxnHostContext,
	},
	timer::wheel::TimerWheel,
	transaction::{FlowTransaction, deferred::DeferredTransaction},
};
use reifydb_model::{
	actors::pending::PendingWrite,
	common::{OnEmpty, WindowKind, WindowNeeds, WindowRequirements, WindowSize, WindowSizeDomain},
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	key::operator::{
		keyspace::suffix_width_of,
		state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
	},
	operator_with::{ApplyWith, MemberWith, Windows, WithSpan},
};
use reifydb_sdk::{
	error::SdkError,
	flow::{
		operator::{
			ManagedMount, MountedOperator, NostateMount, OperatorMetadata, UnmanagedMount,
			column::operator::OperatorColumn,
			context::{GuestBound, GuestContext, GuestState, Target, Windowed},
			parameter::OperatorParameter,
			sample::{Bars, CarriedBars, Counter, Latest, NAMES, Rename, RollingBars, Sides, TopRows},
			view::{ChangeView, ColumnsView, DiffView, RowView},
			windowed::{
				row::{Carry, RowDriver},
				top_k::TopKDriver,
			},
		},
		port::{
			CallInfo, GuestPort, GuestPortClient, HostPortCall, HostPortClient, HostPortReply, RangePage,
			message::{HostTransport, PortError, decode_all, reply},
			shim::{RANGE_PAGE, Shim, in_process::InProcess, loopback::Loopback},
		},
	},
	row,
};
use reifydb_testing::{
	chaos::operator::event::Row,
	sdk::builders::{TestChangeBuilder, TestOperatorRowBuilder, operator_layout},
};
use reifydb_value::{
	config::ExtensionParams,
	factory::time::millis,
	value::{
		Value,
		constraint::TypeConstraint,
		dictionary::DictionaryEntryId,
		row_number::RowNumber,
		value_type::{ValueType, scalar::ScalarType},
	},
};

use super::{Fixture, MEMBER, OPERATOR, at, extern_c};
use crate::{operator::PortOperator, shim::extern_c::ExternC};

const OTHER_MEMBER: OperatorId = OperatorId(9);
const COINS: [&str; 3] = ["btc", "eth", "sol"];
const ROUNDS_MAX: usize = 100;
const SPACE: KeyspaceId = KeyspaceId::GUEST_ACCUMULATOR;

const BYTE_PATHS: [Path; 5] =
	[Path::Loopback(1), Path::Loopback(2), Path::Loopback(4), Path::Loopback(usize::MAX), Path::ExternC];

const STREAM: &[Step] = &[
	Step::Insert(&[(1, "btc", 2.0, 10), (2, "eth", 3.0, 20), (3, "btc", 5.0, 30), (4, "sol", 6.0, 35)]),
	Step::Insert(&[(5, "btc", 7.0, 90), (6, "eth", 11.0, 110), (7, "btc", 8.0, 95), (8, "btc", 9.0, 40)]),
	Step::Update(&[((3, "btc", 5.0, 30), (3, "btc", 6.5, 30)), ((6, "eth", 11.0, 110), (6, "sol", 1.0, 110))]),
	Step::Watermark(160),
	Step::Remove(&[(7, "btc", 8.0, 95), (4, "sol", 6.0, 35)]),
	Step::Insert(&[(9, "btc", 13.0, 210), (10, "sol", 1.0, 215), (11, "eth", 4.0, 220)]),
	Step::Watermark(1_000),
	Step::Insert(&[(12, "btc", 21.0, 1_210)]),
];

type Priced = (u64, &'static str, f64, u64);

enum Step {
	Insert(&'static [Priced]),
	Update(&'static [(Priced, Priced)]),
	Remove(&'static [Priced]),
	Watermark(u64),
}

#[derive(Debug, Clone, Copy)]
enum Path {
	InProcess,
	Loopback(usize),
	ExternC,
}

struct OverExternC;

impl Shim for OverExternC {
	type Guest<M: MountedOperator + OperatorMetadata + 'static> = GuestPortClient<ExternC>;

	fn page(&self) -> NonZeroUsize {
		RANGE_PAGE
	}

	fn guest<M: MountedOperator + OperatorMetadata + 'static>(&self) -> GuestPortClient<ExternC> {
		extern_c::<M>()
	}
}

fn params() -> ExtensionParams {
	ExtensionParams::new("paths", HashMap::new())
}

fn over<M>(shim: impl Shim, with: &ApplyWith) -> BoxedHostOperator
where
	M: MountedOperator + OperatorMetadata + 'static,
{
	Box::new(PortOperator::create(shim.guest::<M>(), OPERATOR, &params(), with).unwrap())
}

fn mounted<M>(path: Path, with: &ApplyWith, input: &RowLayout) -> ApplyOperator
where
	M: MountedOperator + OperatorMetadata + 'static,
{
	let inner = match path {
		Path::InProcess => over::<M>(InProcess, with),
		Path::Loopback(page) => over::<M>(
			Loopback {
				page: NonZeroUsize::new(page).unwrap(),
			},
			with,
		),
		Path::ExternC => over::<M>(OverExternC, with),
	};
	let declared = inner.output_layout().unwrap().map(|layout| layout.user_layout().unwrap());
	let parent = input.user_layout().unwrap();
	let output = output_layout_of(Some(parent), declared, &inner.output_dictionaries()).unwrap();
	ApplyOperator::new(output, OPERATOR, inner, with)
		.unwrap()
		.with_input_layout(Some(input.clone()))
		.with_bound_layouts()
		.unwrap()
}

struct Input {
	fields: Vec<RowShapeField>,
	names: Option<Vec<DictionaryEntryId>>,
}

impl Input {
	fn plain() -> Self {
		Self {
			fields: vec![
				RowShapeField::of("name", ValueType::Utf8),
				RowShapeField::of("price", ValueType::Float64),
			],
			names: None,
		}
	}

	fn by_id() -> Self {
		let name = TypeConstraint::dictionary(NAMES, ValueType::Uint32, ScalarType::Utf8);
		Self {
			fields: vec![RowShapeField::new("name", name), RowShapeField::of("price", ValueType::Float64)],
			names: Some(Vec::new()),
		}
	}

	fn intern(&mut self, fixture: &mut Fixture) {
		let ids = fixture.dictionary_as(NAMES, &COINS.map(Value::utf8));
		if let Some(names) = &mut self.names {
			*names = ids;
		}
	}

	fn row(&self, (number, name, price, time): Priced) -> Row {
		let name = match &self.names {
			None => Value::utf8(name),
			Some(ids) => {
				let at = COINS.iter().position(|coin| *coin == name).unwrap();
				Value::dictionary_id(ids[at], ScalarType::Utf8)
			}
		};
		TestOperatorRowBuilder::new(number)
			.with_values(vec![name, Value::float64(price)])
			.with_fields(self.fields.clone())
			.with_time(at(time))
			.build()
	}

	fn change(&self, step: &Step) -> Change {
		let change = TestChangeBuilder::new();
		match step {
			Step::Insert(rows) => rows.iter().fold(change, |change, row| change.insert(self.row(*row))),
			Step::Remove(rows) => rows.iter().fold(change, |change, row| change.remove(self.row(*row))),
			Step::Update(rows) => rows
				.iter()
				.fold(change, |change, (pre, post)| change.update(self.row(*pre), self.row(*post))),
			Step::Watermark(_) => change,
		}
		.build()
	}
}

#[derive(Debug, PartialEq)]
struct Trace {
	metadata: String,
	steps: Vec<Vec<String>>,
	sample: String,
}

impl Trace {
	fn emitted(&self) -> usize {
		self.steps.iter().flatten().filter(|line| line.contains("Row {") && line.starts_with("out")).count()
	}

	fn fired(&self) -> usize {
		self.steps.iter().flatten().filter(|line| line.starts_with("timer")).count()
	}

	fn wrote(&self) -> usize {
		self.steps.iter().flatten().filter(|line| line.starts_with("write")).count()
	}

	fn text(&self) -> String {
		let steps = self.steps.iter().map(|step| step.join("\n") + "\n").collect::<Vec<_>>();
		format!("{}\n\n{}\n{}\n", self.metadata, steps.join("\n"), self.sample)
	}

	fn assert_recorded(&self, name: &str) {
		let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("golden/paths").join(name);
		let text = self.text();
		if var("REIFYDB_GOLDEN_WRITE").is_ok_and(|write| write == "1") {
			write(&path, &text).unwrap();
		}
		let recorded = read_to_string(&path).unwrap();
		let first = recorded.lines().zip(text.lines()).find(|(recorded, now)| recorded != now);
		assert_eq!(first, None, "{name} no longer runs as recorded");
		assert_eq!(recorded, text, "{name} no longer runs as recorded");
	}
}

fn hex(bytes: &[u8]) -> String {
	bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn host<'a>(txn: &'a mut DeferredTransaction, operator: &ApplyOperator) -> TxnHostContext<'a, DeferredTransaction> {
	TxnHostContext::with_forget(txn, OPERATOR, operator.forget()).with_member_states(operator.member_states())
}

fn fire(fixture: &mut Fixture, operator: &mut ApplyOperator, watermark: u64, log: &mut Vec<String>) {
	fixture.txn.set_flow_watermark(at(watermark));
	for _ in 0..ROUNDS_MAX {
		let due = TimerWheel::pop_due(OPERATOR, &mut fixture.txn, at(watermark), usize::MAX).unwrap();
		if due.is_empty() {
			return;
		}
		for timer in due {
			log.push(format!("timer {timer:?}"));
			fixture.txn.set_batch_time(Some(timer.due));
			let output = operator.on_timer(&mut host(&mut fixture.txn, operator), timer).unwrap();
			log.push(format!("out {output:?}"));
		}
	}
	panic!("the timers never drain");
}

fn trace<M>(path: Path, with: &ApplyWith, input: &mut Input, steps: &[Step]) -> Trace
where
	M: MountedOperator + OperatorMetadata + 'static,
{
	let mut fixture = Fixture::new();
	let mut operator = mounted::<M>(path, with, &operator_layout(input.fields.clone()).unwrap());
	let mut trace = Trace {
		metadata: format!("{:?} {:?}", operator.capabilities(), HostOperator::output_layout(&operator)),
		steps: Vec::new(),
		sample: String::new(),
	};
	for step in steps {
		input.intern(&mut fixture);
		let mut log = Vec::new();
		match step {
			Step::Watermark(watermark) => fire(&mut fixture, &mut operator, *watermark, &mut log),
			rows => {
				fixture.txn.set_batch_time(Some(at(5_000)));
				let mut host = host(&mut fixture.txn, &operator);
				let output = operator.apply(&mut host, input.change(rows)).unwrap();
				log.push(format!("out {output:?}"));
			}
		}
		let pending = fixture.txn.pending();
		log.extend(pending.iter_sorted().map(|(key, write)| {
			let key = hex(key.as_slice());
			match write {
				PendingWrite::Set(row) => format!("write {key} = {}", hex(row)),
				PendingWrite::Remove {
					announce,
				} => format!("write {key} removed {announce:?}"),
			}
		}));
		log.push(format!("forget {:?}", pending.forgets()));
		fixture.commit();
		trace.steps.push(log);
	}
	trace.sample = format!("{:?}", operator.sample());
	trace
}

fn same_on_every_path<M>(with: &ApplyWith, steps: &[Step]) -> Trace
where
	M: MountedOperator + OperatorMetadata + 'static,
{
	let [plain, by_id] = [Input::plain(), Input::by_id()].map(|mut input| {
		let direct = trace::<M>(Path::InProcess, with, &mut input, steps);
		for path in BYTE_PATHS {
			let bytes = trace::<M>(path, with, &mut input, steps);
			assert_eq!(bytes.metadata, direct.metadata, "{path:?}");
			for (step, (bytes, direct)) in bytes.steps.iter().zip(&direct.steps).enumerate() {
				let first = bytes.iter().zip(direct).find(|(bytes, direct)| bytes != direct);
				assert_eq!(
					first,
					None,
					"{} over {path:?} differs from in process in step {step}",
					M::NAME
				);
				assert_eq!(bytes.len(), direct.len(), "{} over {path:?}, step {step}", M::NAME);
			}
			assert_eq!(bytes, direct, "{} over {path:?}", M::NAME);
		}
		assert!(direct.emitted() > 0, "{} emits nothing, the comparison proves nothing", M::NAME);
		direct
	});
	assert_eq!(plain.emitted(), by_id.emitted());
	plain
}

fn windowed(windows: Windows) -> ApplyWith {
	ApplyWith {
		windows,
		drop: Some(WithSpan::Duration(millis(50))),
		forget: None,
	}
}

fn tumbling(size: u64) -> WindowKind {
	WindowKind::Tumbling {
		size: WindowSize::Duration(millis(size)),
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

fn single(kind: WindowKind) -> ApplyWith {
	windowed(Windows::Single(kind, None))
}

fn assert_busy(trace: &Trace) {
	assert!(trace.fired() > 0 && trace.wrote() > 0, "no timer fired or no state was written: {trace:?}");
}

#[test]
fn a_managed_operator_runs_the_same_on_every_path() {
	let forget = ApplyWith {
		forget: Some(millis(1_000)),
		..ApplyWith::default()
	};
	let steps = [
		Step::Insert(&[(1, "btc", 2.0, 10), (2, "eth", 3.0, 20), (3, "btc", 5.0, 30)]),
		Step::Insert(&[(4, "sol", 2.0, 10), (5, "btc", 3.0, 20)]),
		Step::Watermark(6_000),
	];
	let trace = same_on_every_path::<ManagedMount<Counter>>(&forget, &steps);
	assert_busy(&trace);
	trace.assert_recorded("managed.txt");
}

#[test]
fn an_unmanaged_operator_runs_the_same_on_every_path() {
	let trace = same_on_every_path::<UnmanagedMount<Latest>>(&ApplyWith::default(), STREAM);
	trace.assert_recorded("unmanaged.txt");
	assert!(trace.wrote() > 0);
}

#[test]
fn a_nostate_operator_reads_both_sides_the_same_on_every_path() {
	let steps = [Step::Update(&[((3, "btc", 5.0, 30), (3, "eth", 6.5, 30))])];
	same_on_every_path::<NostateMount<Sides>>(&ApplyWith::default(), &steps).assert_recorded("nostate.txt");
}

#[test]
fn a_member_emit_and_the_dictionary_run_the_same_on_every_path() {
	same_on_every_path::<NostateMount<Rename>>(&ApplyWith::default(), STREAM).assert_recorded("member_emit.txt");
}

#[test]
fn a_tumbling_operator_runs_the_same_on_every_path() {
	let trace = same_on_every_path::<RowDriver<Bars>>(&single(tumbling(100)), STREAM);
	assert_busy(&trace);
	trace.assert_recorded("tumbling.txt");
}

#[test]
fn a_session_operator_runs_the_same_on_every_path() {
	// Session rows that extend an open session move its seal timer in a batch, no other window kind does.
	let gap = WindowKind::Session {
		gap: millis(50),
	};
	let trace = same_on_every_path::<RowDriver<Bars>>(&single(gap), STREAM);
	assert_busy(&trace);
	trace.assert_recorded("session.txt");
}

#[test]
fn a_rolling_operator_runs_the_same_on_every_path() {
	let trace = same_on_every_path::<RowDriver<RollingBars>>(&single(rolling()), STREAM);
	assert_busy(&trace);
	trace.assert_recorded("rolling.txt");
}

#[test]
fn a_member_window_operator_runs_the_same_on_every_path() {
	let member = |state, size| MemberWith {
		state,
		window: tumbling(size),
		immutable: None,
	};
	let with = windowed(Windows::Members(vec![member(MEMBER, 100), member(OTHER_MEMBER, 200)]));
	let trace = same_on_every_path::<RowDriver<Bars>>(&with, STREAM);
	assert_busy(&trace);
	trace.assert_recorded("member_window.txt");
}

#[test]
fn a_carry_operator_runs_the_same_on_every_path() {
	let trace = same_on_every_path::<RowDriver<CarriedBars, Carry>>(&single(tumbling(100)), STREAM);
	assert_busy(&trace);
	trace.assert_recorded("carry.txt");
}

#[test]
fn a_top_k_operator_runs_the_same_on_every_path() {
	let trace = same_on_every_path::<TopKDriver<TopRows>>(&single(rolling()), STREAM);
	assert_busy(&trace);
	trace.assert_recorded("top_k.txt");
}

struct Ledger;

struct Read {
	reader: String,
	id: u64,
	price: u64,
}

row!(Read {
	reader: String,
	id: u64,
	price: u64
});

const fn column(name: &'static str, value_type: ValueType) -> OperatorColumn {
	OperatorColumn {
		name,
		type_constraint: TypeConstraint::of(value_type),
		description: "",
		dictionary_of: None,
	}
}

impl OperatorMetadata for Ledger {
	const NAME: &'static str = "ledger";
	const VERSION: &'static str = "1";
	const DESCRIPTION: &'static str = "answers what its ranges read";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		column("reader", ValueType::Utf8),
		column("id", ValueType::Uint64),
		column("price", ValueType::Uint64),
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

fn suffix(id: u64) -> Vec<u8> {
	let mut suffix = vec![0xaa; suffix_width_of(SPACE).unwrap()];
	let from = suffix.len() - 8;
	suffix[from..].copy_from_slice(&id.to_be_bytes());
	suffix
}

fn id_of(key: &GroupStateKey) -> u64 {
	let bytes = key.as_slice();
	u64::from_be_bytes(bytes[bytes.len() - 8..].try_into().unwrap())
}

impl MountedOperator for Ledger {
	type Class = Windowed;

	const WINDOW: WindowRequirements = WindowRequirements {
		takes_window: false,
		kinds: &[],
		domain: WindowSizeDomain::Time,
		needs: WindowNeeds::NONE,
	};

	fn create(_: OperatorId, _: &ExtensionParams, _: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Windowed>, change: impl ChangeView) -> Result<(), SdkError> {
		let groups = [GroupId::of(&EncodedKey::new("a")), GroupId::ROOT];
		for index in 0..change.diff_count() {
			let diff = change.diff(index).unwrap();
			let (columns, gone) = match (diff.post(), diff.pre()) {
				(Some(post), _) => (post, false),
				(None, pre) => (pre.unwrap(), true),
			};
			for row in (0..columns.row_count()).map(|row| columns.row(row).unwrap()) {
				let key = |group: &GroupId| {
					GroupStateKey::new(*group, SPACE, suffix(row.row_number().unwrap().0))
				};
				let price = (row.f64("price")?.unwrap() as u64).encode_state().unwrap();
				let keys = groups.each_ref().map(key);
				match gone {
					true => ctx.window_state().remove_bytes(&keys)?,
					false => ctx
						.window_state()
						.set_bytes(keys.map(|key| (key, price.clone())).to_vec())?,
				}
			}
		}
		let (third, eighth) = (suffix(3), suffix(8));
		let mut read = Vec::new();
		for (reader, group, start, end, limit) in [
			("all", groups[0], GuestBound::Unbounded, GuestBound::Unbounded, None),
			("root", groups[1], GuestBound::Unbounded, GuestBound::Unbounded, None),
			("some", groups[0], GuestBound::Unbounded, GuestBound::Unbounded, Some(3)),
			("from", groups[0], GuestBound::Excluded(&third), GuestBound::Included(&eighth), None),
			("part", groups[0], GuestBound::Included(&third), GuestBound::Excluded(&eighth), Some(2)),
		] {
			ctx.window_state().range_bytes_visit(group, SPACE, start, end, limit, &mut |key, row| {
				read.push((reader, id_of(&key), row));
				Ok(())
			})?;
			let last = ctx.window_state().last_bytes(group, SPACE, start, end)?;
			read.extend(last.map(|(key, row)| ("last", id_of(&key), row)));
		}
		let (swept, complete) = ctx.window_state().sweep_bytes(&groups[..1], 5, KeyspaceMask::windowed())?;
		read.extend(swept.into_iter().map(|(key, row)| {
			(
				if complete {
					"swept"
				} else {
					"cut"
				},
				id_of(&key),
				row,
			)
		}));
		let time = [ctx.batch_time()];
		for (number, (reader, id, row)) in (0..).zip(read) {
			let read = Read {
				reader: reader.to_string(),
				id,
				price: u64::decode_state(&row).unwrap(),
			};
			ctx.emit_insert(Target::All, [&read], &[RowNumber(number)], &time)?;
		}
		Ok(())
	}
}

#[test]
fn ranges_over_pending_and_stored_rows_read_the_same_on_every_path() {
	// each step reads rows of earlier commits and of its own batch, a wrong resume loses one of the two at a page
	// edge
	let steps = STREAM;
	let trace = same_on_every_path::<Ledger>(&ApplyWith::default(), steps);
	trace.assert_recorded("ranges.txt");
	let read = |step: usize, reader: &str| trace.steps[step].join("").matches(&format!("\"{reader}\"")).count();
	assert_eq!([read(1, "all"), read(1, "root"), read(1, "some"), read(1, "part")], [8, 8, 3, 2]);
	assert_eq!([read(1, "from"), read(1, "cut"), read(4, "all")], [5, 5, 6]);
}

#[test]
fn ranges_over_more_rows_than_one_page_read_the_same_on_every_path() {
	// a plugin asks for pages of a fixed size, with fewer rows than one page its resume key is never used
	let rows = (1..=2 * RANGE_PAGE.get() as u64 + 3).map(|number| (number, "btc", number as f64, number));
	let rows: &'static [Priced] = rows.collect::<Vec<_>>().leak();
	let trace =
		same_on_every_path::<Ledger>(&ApplyWith::default(), &[Step::Insert(rows), Step::Remove(&rows[..1])]);
	assert_eq!(trace.steps[0].join("").matches("\"all\"").count(), rows.len());
	assert_eq!(trace.steps[1].join("").matches("\"all\"").count(), rows.len() - 1);
}

struct Asked(Vec<usize>);

impl HostTransport for Asked {
	fn call(&mut self, message: &[u8]) -> Result<Vec<u8>, SdkError> {
		let answer = match decode_all(message).map_err(PortError::from)? {
			HostPortCall::StateRange {
				page,
				..
			} => {
				self.0.push(page.get());
				HostPortReply::StateRange(RangePage {
					rows: Vec::new(),
					resume: None,
				})
			}
			HostPortCall::StateLast {
				..
			} => HostPortReply::StateLast(None),
			HostPortCall::StateSweep {
				..
			} => HostPortReply::StateSweep((Vec::new(), true)),
			_ => return Err(SdkError::Other("the host only knows reads".to_string())),
		};
		Ok(reply(message[0], Ok(answer))?)
	}
}

#[test]
fn a_plugin_reads_ranges_in_pages_of_the_fixed_size() {
	// one page for a whole range would build a message of any size, up to the limit where the call fails
	let mut guest = extern_c::<Ledger>();
	guest.create(OPERATOR, &params(), &ApplyWith::default()).unwrap();
	let mut host = HostPortClient {
		transport: Asked(Vec::new()),
	};
	let info = CallInfo {
		batch_time: at(1),
		forgets_groups: false,
		continues: false,
		more: false,
	};
	guest.apply(&mut host, info, &TestChangeBuilder::new().build(), &[]).unwrap();
	assert_eq!(host.transport.0, [128, 128, 3, 128, 2]);
}
