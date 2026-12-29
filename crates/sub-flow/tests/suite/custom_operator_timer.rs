// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! A custom operator arms a timer and is called back when the flow watermark passes it. The
//! operator never reads a clock and is never handed a timestamp on apply: it arms off the row's own
//! #time, and the due timer fires inside the flow transaction that carried the flow watermark past it.

use std::path::Path;

use reifydb::SqliteConfig;
use reifydb_codec::{key::encoded::EncodedKey, result_set::ResultSet};
use reifydb_model::{
	flow::parameter::ParameterKind,
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	key::operator::state::{group::GroupId, range::unmanaged_key_in},
	operator_with::ApplyWith,
	state::timer::TimerKind,
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		OperatorMetadata, UnmanagedOperator,
		column::operator::OperatorColumn,
		context::{ClassState, GuestContext, Target, Unmanaged},
		kind::{OperatorKind, UnmanagedKind},
		parameter::OperatorParameter,
		timer::Timer,
		view::{ChangeView, ColumnsView, DiffView, RowView},
	},
	row,
};
use reifydb_testing::{db::TestDb, flow::rows::row_values, prelude::*, tempdir::temp_dir};
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	params::Params,
	value::{
		Value, constraint::TypeConstraint, datetime::DateTime, diff_type::DiffType, duration::Duration,
		identity::IdentityId, system_columns::SystemColumn, value_type::ValueType,
	},
};

const TIMEOUT: Duration = Duration::from_seconds_const(20);

// How long after a row's own event time the operator asks to be woken.
const DELAY_MS: i64 = 1_000;

const ALARM_COLUMNS: &[OperatorColumn] = &[
	OperatorColumn {
		name: "g",
		type_constraint: TypeConstraint::of(ValueType::Int32),
		description: "group key carried through the timer key",
		dictionary_of: None,
	},
	OperatorColumn {
		name: "fired_at",
		type_constraint: TypeConstraint::of(ValueType::Int64),
		description: "the instant the timer was armed for, as handed back on the callback",
		dictionary_of: None,
	},
];

struct AlarmRow {
	g: i32,
	fired_at: i64,
}

row!(AlarmRow {
	g: i32,
	fired_at: i64
});

struct Alarm;

impl OperatorMetadata for Alarm {
	const NAME: &'static str = "alarm";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test-only operator that emits solely from timer callbacks";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = ALARM_COLUMNS;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = ALARM_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for Alarm {
	type Kind = UnmanagedKind;
}

fn group_key(g: i32) -> EncodedKey {
	EncodedKey::new(g.to_be_bytes())
}

impl UnmanagedOperator for Alarm {
	const UNMANAGED_BECAUSE: &'static str = "test operator";
	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Alarm)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Unmanaged>, change: impl ChangeView) -> Result<(), SdkError> {
		// Emits nothing. Every row this operator produces comes out of on_timer, so a view row is
		// proof that a callback ran - not that a change passed through.
		for i in 0..change.diff_count() {
			let Some(diff) = change.diff(i) else {
				continue;
			};
			if !matches!(diff.kind(), DiffType::Insert) {
				continue;
			}
			let Some(post) = diff.post() else {
				continue;
			};
			for r in 0..post.row_count() {
				let row = post.row(r).expect("row");
				let g = row.i32("g").unwrap().expect("g");
				// The row's own event time; the operator is never told "now".
				let at = row
					.row_time()
					.expect("the substrate must populate #time on an event-time source");
				let key = group_key(g);
				let wake = DateTime::from_millis(at.to_millis() + DELAY_MS);
				ctx.arm_timer(wake, TimerKind::Seal, &key)?;
			}
		}
		Ok(())
	}

	fn on_timer(&mut self, ctx: &mut impl GuestContext<Unmanaged>, timer: Timer<'_>) -> Result<(), SdkError> {
		let g = i32::from_be_bytes(timer.key.try_into().expect("the timer key round-trips the group key"));
		let key = group_key(g);
		let group = GroupId::of(&key);

		let fired_at = timer.due.to_millis();

		let (row_number, _is_new) = ctx.get_or_create_row_numbers(group, &[key])?.remove(0);
		ctx.emit_insert(
			Target::All,
			&[AlarmRow {
				g,
				fired_at,
			}],
			&[row_number],
			&vec![ctx.batch_time(); (&[row_number]).len()],
		)?;
		Ok(())
	}
}

fn setup() -> TestDb {
	TestDb::builder().running_clock().with_flow(|f| f.register_operator::<Alarm>()).memory()
}

fn query_internal(db: &TestDb, rql: &str) -> Vec<ResultSet> {
	let result = db.engine().begin_query(IdentityId::root()).expect("begin query").rql(rql, Params::None);
	if let Some(e) = result.error {
		panic!("internal query failed: {e:?}\nrql: {rql}")
	}
	result.result_sets
}

fn declare(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, ts: datetime } with { time: event(ts) }");
	db.admin(
		"CREATE DEFERRED VIEW app::v { g: int32, fired_at: int64 } AS { FROM app::t APPLY alarm{} WITH { drop: 1h } }",
	);
}

#[test]
fn an_armed_timer_fires_only_once_the_flow_watermark_passes_it() {
	// A timer armed for event instant T must stay silent while the flow's operator watermark sits
	// below T, however much real time passes or however many other rows arrive. Arriving rows are
	// the only thing that moves time forward.
	let db = setup();
	declare(&db);

	// Arms a callback for event instant 1000. The flow watermark is 0, so nothing is due.
	db.command(r#"INSERT app::t [{ id: 1, g: 1, ts: "1970-01-01T00:00:00Z" }]"#);

	// Advances the flow watermark to 500, still under 1000, separating "the flow watermark passed it" from
	// "another change came through".
	db.command(r#"INSERT app::t [{ id: 2, g: 2, ts: "1970-01-01T00:00:00.500Z" }]"#);
	db.await_all_flows_advancing(TIMEOUT);

	assert_eq!(
		db.row_count("FROM app::v"),
		0,
		"no timer is due at flow watermark 500; the view must still be empty"
	);

	// Crosses both armed instants (1000 and 1500) at once.
	db.command(r#"INSERT app::t [{ id: 3, g: 3, ts: "1970-01-01T00:01:00Z" }]"#);

	db.await_row_count_advancing("FROM app::v", 2, TIMEOUT);
}

#[test]
fn a_fired_timer_hands_back_the_instant_and_key_it_was_armed_with() {
	// The callback is the only channel through which an operator learns anything about time, so the
	// (at, key) pair must come back byte for byte as armed - operators key state by the instant, so
	// a truncation or rescale anywhere on the wire corrupts it silently.
	let db = setup();
	declare(&db);

	db.command(r#"INSERT app::t [{ id: 1, g: 7, ts: "1970-01-01T00:00:02.250Z" }]"#);
	// Carries the flow watermark past group 7's armed instant, and arms its own for 601000.
	db.command(r#"INSERT app::t [{ id: 2, g: 9, ts: "1970-01-01T00:10:00Z" }]"#);
	// Carries the flow watermark past group 9's. Its own timer (661000) stays armed and unfired, which
	// is what holds the view at exactly two rows.
	db.command(r#"INSERT app::t [{ id: 3, g: 11, ts: "1970-01-01T00:11:00Z" }]"#);

	db.await_row_count_advancing("FROM app::v", 2, TIMEOUT);

	let armed = |g: i32, fired_at: i64| {
		let rql = format!("FROM app::v filter {{ g == {g} and fired_at == {fired_at} }}");
		assert_eq!(
			db.row_count(&rql),
			1,
			"group {g} must be called back at exactly {fired_at}; view now: {:?}",
			db.query_as_root("FROM app::v", ())
		);
	};

	// 2250 + 1000, sub-second precision intact: a millisecond lost anywhere on the wire shows here.
	armed(7, 3_250);
	armed(9, 601_000);

	assert_eq!(
		db.row_count("FROM app::v"),
		2,
		"only timers the flow watermark has passed may fire; group 11's is still armed"
	);
}

#[test]
fn a_row_emitted_from_a_timer_carries_the_firing_instant_as_its_event_time() {
	// A timer emission is an event-time fact: it happened at the instant armed for, not at the
	// wall-clock moment the callback ran. Stamping from the clock yanks every downstream
	// event-time consumer's flow watermark to the present, invisibly in the view's own columns.
	let db = setup();
	declare(&db);

	db.command(r#"INSERT app::t [{ id: 1, g: 7, ts: "1970-01-01T00:00:02.250Z" }]"#);
	db.command(r#"INSERT app::t [{ id: 2, g: 9, ts: "1970-01-01T00:10:00Z" }]"#);

	db.await_row_count_advancing("FROM app::v", 1, TIMEOUT);

	let result_sets = query_internal(&db, "FROM app::v filter { g == 7 }");
	let stamps: Vec<DateTime> =
		result_sets.iter().flat_map(|result_set| time(result_set).expect("#time")).collect();

	assert_eq!(
		stamps,
		vec![DateTime::from_millis(3_250)],
		"the emitted row's #time must be the instant the timer fired for, not the wall clock"
	);
}

#[test]
fn interning_inside_a_callback_stamps_the_firing_instant_not_the_change_that_woke_it() {
	// A group with no further input of its own must still fire on another group's flow watermark.
	let db = setup();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, ts: datetime } with { time: event(ts) }");
	db.admin(
		"CREATE DEFERRED VIEW app::v { g: int32, fired_at: int64 } AS { FROM app::t APPLY alarm{} WITH { drop: 1s } }",
	);

	db.command(r#"INSERT app::t [{ id: 1, g: 1, ts: "2026-01-01T00:00:00Z" }]"#);
	// Releases group 1's timer, which re-interns group 1 from inside the callback.
	db.command(r#"INSERT app::t [{ id: 2, g: 2, ts: "2026-01-01T00:10:00Z" }]"#);

	assert_eq!(
		db.await_row_count_advancing("FROM app::v filter { g == 1 }", 1, TIMEOUT),
		1,
		"group 1's timer must be released by the second insert's flow watermark and re-intern from inside \
		 the callback"
	);
}

struct Snooze {
	disarm_offset_ms: i64,
}

impl OperatorMetadata for Snooze {
	const NAME: &'static str = "snooze";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str =
		"test-only operator that re-arms one timer per group, cancelling the instant it armed before";
	const PARAMETERS: &'static [OperatorParameter] = &[OperatorParameter {
		name: "disarm_offset",
		kind: ParameterKind::Integer,
		required: false,
		description: "Milliseconds between the due time and the disarmed one, 0 when left out",
	}];
	const INPUT_COLUMNS: &'static [OperatorColumn] = ALARM_COLUMNS;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = ALARM_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for Snooze {
	type Kind = UnmanagedKind;
}

impl UnmanagedOperator for Snooze {
	const UNMANAGED_BECAUSE: &'static str = "test operator";
	fn create(_operator_id: OperatorId, params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Snooze {
			disarm_offset_ms: params.i64_or("disarm_offset", 0)?,
		})
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Unmanaged>, change: impl ChangeView) -> Result<(), SdkError> {
		// The session-window shape reduced to essentials: every row pushes the group's wake-up
		// later, so the instant armed a moment ago must be cancelled rather than left to fire.
		for i in 0..change.diff_count() {
			let Some(diff) = change.diff(i) else {
				continue;
			};
			if !matches!(diff.kind(), DiffType::Insert) {
				continue;
			}
			let Some(post) = diff.post() else {
				continue;
			};
			for r in 0..post.row_count() {
				let row = post.row(r).expect("row");
				let g = row.i32("g").unwrap().expect("g");
				let at = row
					.row_time()
					.expect("the substrate must populate #time on an event-time source");
				let key = group_key(g);
				let group = GroupId::of(&key);
				let armed_key = unmanaged_key_in(group, &[]).expect("an empty id fits the keyspace");

				let prior = ctx.state().get::<i64>(std::slice::from_ref(&armed_key))?.pop().flatten();
				if let Some(prior) = prior {
					// Zero in the honest case; non-zero aims the disarm past what
					// was armed, which is how the control test proves the wheel
					// matches on the exact instant.
					let target = prior + self.disarm_offset_ms;
					ctx.disarm_timer(DateTime::from_millis(target), TimerKind::Seal, &key)?;
				}

				let wake = at.to_millis() + DELAY_MS;
				ctx.arm_timer(DateTime::from_millis(wake), TimerKind::Seal, &key)?;
				ctx.state().set(&[(armed_key.clone(), wake)])?;
			}
		}
		Ok(())
	}

	fn on_timer(&mut self, ctx: &mut impl GuestContext<Unmanaged>, timer: Timer<'_>) -> Result<(), SdkError> {
		let g = i32::from_be_bytes(timer.key.try_into().expect("the timer key round-trips the group key"));
		let group = GroupId::of(&group_key(g));
		let fired_at = timer.due.to_millis();

		// Keyed by the firing instant, not the group, so a timer that should have been cancelled
		// surfaces as an extra row instead of overwriting the surviving timer's.
		let row_key = EncodedKey::new(timer.due.to_millis().to_be_bytes());
		let (row_number, _is_new) = ctx.get_or_create_row_numbers(group, &[row_key])?.remove(0);
		ctx.emit_insert(
			Target::All,
			&[AlarmRow {
				g,
				fired_at,
			}],
			&[row_number],
			&vec![ctx.batch_time(); (&[row_number]).len()],
		)?;
		Ok(())
	}
}

fn setup_snooze() -> TestDb {
	TestDb::builder().running_clock().with_flow(|f| f.register_operator::<Snooze>()).memory()
}

fn declare_snooze(db: &TestDb, config: &str) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, ts: datetime } with { time: event(ts) }");
	db.admin(&format!(
		"CREATE DEFERRED VIEW app::v {{ g: int32, fired_at: int64 }} AS {{ FROM app::t APPLY snooze{{{}}} WITH {{ drop: 1h }} }}",
		config
	));
}

fn feed_snooze(db: &TestDb) {
	// Group 1 arms at 1000, then re-arms at 1500 and cancels the 1000. Group 99 exists only to
	// carry the flow watermark past both instants without touching group 1's armed timer.
	db.command(r#"INSERT app::t [{ id: 1, g: 1, ts: "1970-01-01T00:00:00Z" }]"#);
	db.command(r#"INSERT app::t [{ id: 2, g: 1, ts: "1970-01-01T00:00:00.500Z" }]"#);
	db.command(r#"INSERT app::t [{ id: 3, g: 99, ts: "1970-01-01T00:01:00Z" }]"#);
}

#[test]
fn a_guest_can_disarm_a_timer_it_armed() {
	// Every window kind re-arms as its last event time rises, and session windows re-arm on every
	// row, so without disarm the wheel accumulates one stale timer per row and each fires a seal
	// for a window that has already moved on. Driven through the FFI callback, not the wheel.
	let db = setup_snooze();
	declare_snooze(&db, "");
	feed_snooze(&db);

	db.await_row_count_advancing("FROM app::v", 1, TIMEOUT);

	assert_eq!(
		db.row_count("FROM app::v filter { fired_at == 1500 }"),
		1,
		"the surviving re-armed timer must fire at the instant the last row pushed it to"
	);
	assert_eq!(
		db.row_count("FROM app::v filter { fired_at == 1000 }"),
		0,
		"the instant the operator cancelled must never fire"
	);
}

#[test]
fn a_guest_disarm_must_match_the_exact_instant_it_armed() {
	// The control for the test above. A disarm carries its instant across the FFI boundary as
	// millis; rounded, rescaled or ignored, a disarm aimed anywhere near would still cancel and
	// the test above stays green over a blunt wheel. One millisecond off must miss.
	let db = setup_snooze();
	declare_snooze(&db, " disarm_offset: 1 ");
	feed_snooze(&db);

	db.await_row_count_advancing("FROM app::v", 2, TIMEOUT);

	assert_eq!(
		db.row_count("FROM app::v filter { fired_at == 1000 }"),
		1,
		"a disarm aimed one millisecond off must leave the armed timer alone"
	);
	assert_eq!(db.row_count("FROM app::v filter { fired_at == 1500 }"), 1, "the re-armed timer fires regardless");
}

fn open_with_alarm(path: &Path) -> TestDb {
	TestDb::builder().running_clock().with_flow(|f| f.register_operator::<Alarm>()).sqlite(SqliteConfig::new(path))
}

#[test]
fn a_parent_timer_emission_reaches_its_fused_child() {
	// A fused child sees its parent only through what the parent emitted in the unit's txn, timer callbacks
	// included.
	temp_dir(|dir| {
		let path = dir.join("custom_operator_timer_fused_child.reifydb");
		{
			let mut db = open_with_alarm(&path);
			declare(&db);
			db.admin(
				"CREATE DEFERRED VIEW app::c { g: int32, fired_at: int64 } AS { FROM app::v | filter { g != 9 } }",
			);
			db.await_all_flows_advancing(TIMEOUT);
			db.stop();
		}
		let mut db = open_with_alarm(&path);
		db.await_all_flows_advancing(TIMEOUT);

		db.command(r#"INSERT app::t [{ id: 1, g: 1, ts: "1970-01-01T00:00:00Z" }]"#);
		db.command(r#"INSERT app::t [{ id: 2, g: 2, ts: "1970-01-01T00:01:00Z" }]"#);
		db.await_row_count_advancing("FROM app::v", 1, TIMEOUT);
		assert_eq!(
			db.await_exact_row_count("FROM app::c", 1, TIMEOUT),
			1,
			"a timer fired by a step must reach app::c"
		);

		db.admin("call storage::advance(app::t, cast('1970-01-01T01:00:00Z', datetime))");
		db.await_row_count_advancing("FROM app::v", 2, TIMEOUT);
		assert_eq!(
			db.await_exact_row_count("FROM app::c", 2, TIMEOUT),
			2,
			"a timer fired with no data behind it must reach app::c too; app::v now: {:?}",
			db.query("FROM app::v")
		);
		db.stop();
		Ok(())
	})
	.unwrap();
}

fn time(result_set: &ResultSet) -> Result<Vec<DateTime>, ValueError> {
	let name = SystemColumn::Time.name();
	if result_set.layout.position(name).is_none() {
		return Ok(Vec::new());
	}
	let values = row_values(&result_set.layout, &result_set.rows, name);
	if values.iter().all(|value| matches!(value, Value::None { .. })) {
		return Ok(Vec::new());
	}
	Ok(values
		.into_iter()
		.map(|value| match value {
			Value::DateTime(at) => at,
			Value::None {
				..
			} => DateTime::default(),
			other => panic!("#time holds {other:?}"),
		})
		.collect())
}
