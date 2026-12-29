// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_flow_window::{
	coord::{ByDateTime, ByU8},
	settings::WindowSettings,
	span::WindowSpan,
};
use reifydb_model::{
	common::{OperatorClass, WindowNeeds, WindowRequirements, WindowSizeDomain},
	error::CoreError,
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	metrics::heap::HeapSize,
	operator_with::ApplyWith,
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		ManagedMount, ManagedOperator, MountedOperator, NostateMount, NostateOperator, OperatorMetadata,
		UnmanagedMount, UnmanagedOperator,
		column::operator::OperatorColumn,
		context::{GuestContext, Managed, Nostate, Unmanaged, Windowed},
		kind::{CarryKind, ManagedKind, NostateKind, OperatorKind, TopKKind, UnmanagedKind, WindowedKind},
		parameter::OperatorParameter,
		view::{ChangeView, ColumnsView},
		windowed::operator::{AllKinds, CarryEmit, Emit, NoRolling, WindowedOperator},
	},
	row,
};
use reifydb_sub_api::subsystem::HealthStatus;
use reifydb_testing::{assert::column_values, db::TestDb, prelude::*, sdk::last_value::LastValue};
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

const G_COLUMNS: &[OperatorColumn] = &[OperatorColumn {
	name: "g",
	type_constraint: TypeConstraint::of(ValueType::Int32),
	description: "group key",
	dictionary_of: None,
}];

const FORGET_HELP: &str = "Only managed operators free state by forget; every other operator refuses it. Remove forget from the with \
                           block.";

const NOSTATE_VIEW: &str =
	"CREATE DEFERRED VIEW app::v { g: int32 } AS { FROM app::t APPLY nostate_probe{} WITH { drop: 2s } }";

struct NostateProbe;

impl OperatorMetadata for NostateProbe {
	const NAME: &'static str = "nostate_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test-only nostate operator that does nothing";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for NostateProbe {
	type Kind = NostateKind;
}

impl NostateOperator for NostateProbe {
	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(NostateProbe)
	}

	fn apply(&mut self, _ctx: &mut impl GuestContext<Nostate>, _change: impl ChangeView) -> Result<(), SdkError> {
		Ok(())
	}
}

struct ManagedProbe;

impl OperatorMetadata for ManagedProbe {
	const NAME: &'static str = "managed_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test-only managed operator that does nothing";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for ManagedProbe {
	type Kind = ManagedKind;
}

impl ManagedOperator for ManagedProbe {
	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(ManagedProbe)
	}

	fn apply(&mut self, _ctx: &mut impl GuestContext<Managed>, _change: impl ChangeView) -> Result<(), SdkError> {
		Ok(())
	}
}

struct UnmanagedProbe;

impl OperatorMetadata for UnmanagedProbe {
	const NAME: &'static str = "unmanaged_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test-only unmanaged operator that does nothing";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for UnmanagedProbe {
	type Kind = UnmanagedKind;
}

impl UnmanagedOperator for UnmanagedProbe {
	const UNMANAGED_BECAUSE: &'static str = "test operator";
	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(UnmanagedProbe)
	}

	fn apply(&mut self, _ctx: &mut impl GuestContext<Unmanaged>, _change: impl ChangeView) -> Result<(), SdkError> {
		Ok(())
	}
}

fn memory() -> TestDb {
	// Every class the create check branches on must be registered, or a skipped branch would read as a pass.
	TestDb::builder()
		.running_clock()
		.with_flow(|f| {
			f.register_operator::<NostateProbe>()
				.register_operator::<ManagedProbe>()
				.register_operator::<UnmanagedProbe>()
		})
		.memory()
}

fn event_time_source(db: &TestDb) {
	// A managed apply is refused with FLOW_073 unless its source carries event time, which would mask FLOW_072.
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, ts: datetime } with { time: event(ts) }");
}

#[test]
fn a_nostate_apply_with_a_with_block_fails_the_create() {
	// A nostate operator honours no seal, so a with block on it must be refused before any flow exists.
	let db = memory();
	event_time_source(&db);

	let Err(err) = db.try_admin(NOSTATE_VIEW) else {
		panic!("a nostate apply carrying a with block must be refused at create");
	};

	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_071", "{diagnostic:?}");
}

#[test]
fn a_managed_apply_without_forget_fails_the_create() {
	// Without forget a managed operator's state has no bound, and flow start is too late to say so.
	let db = memory();
	event_time_source(&db);

	let Err(err) =
		db.try_admin("CREATE DEFERRED VIEW app::v { g: int32 } AS { FROM app::t APPLY managed_probe{} }")
	else {
		panic!("a managed apply without forget must be refused at create");
	};

	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_072", "{diagnostic:?}");
}

#[test]
fn a_managed_apply_with_zero_forget_creates() {
	// Zero forget is a real bound now: no output hold, and the state is freed at the next gate step.
	let db = memory();
	event_time_source(&db);

	let created = db.try_admin(
		"CREATE DEFERRED VIEW app::v { g: int32 } AS { FROM app::t APPLY managed_probe{} WITH { forget: 0s } }",
	);

	assert!(created.is_ok(), "a managed apply with zero forget must create: {created:?}");
}

#[test]
fn a_managed_apply_with_only_drop_fails_the_create() {
	// A drop frees nothing, so it must never stand in for the forget a managed operator needs.
	let db = memory();
	event_time_source(&db);

	let Err(err) = db.try_admin(
		"CREATE DEFERRED VIEW app::v { g: int32 } AS { FROM app::t APPLY managed_probe{} WITH { drop: 2s } }",
	) else {
		panic!("a managed apply with only a drop must be refused at create");
	};

	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_072", "{diagnostic:?}");
	assert_eq!(diagnostic.message, "a managed operator needs 'forget'", "{diagnostic:?}");
}

#[test]
fn an_unmanaged_apply_refuses_forget_and_accepts_drop() {
	// An unmanaged operator owns its state, so a forget must be refused while a drop still cuts its late input.
	let db = memory();
	event_time_source(&db);

	let Err(err) = db.try_admin(
		"CREATE DEFERRED VIEW app::f { g: int32 } AS { FROM app::t APPLY unmanaged_probe{} WITH { forget: 1h } }",
	) else {
		panic!("an unmanaged apply with a forget must be refused at create");
	};
	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_080", "{diagnostic:?}");

	let created = db.try_admin(
		"CREATE DEFERRED VIEW app::d { g: int32 } AS { FROM app::t APPLY unmanaged_probe{} WITH { drop: 2s } }",
	);
	assert!(created.is_ok(), "an unmanaged apply with a drop must create: {created:?}");
}

#[test]
fn an_unmanaged_apply_with_a_with_block_creates_without_a_with_check() {
	// A check that also caught unmanaged operators would refuse every view that legitimately declares drop.
	let db = memory();
	event_time_source(&db);

	let created = db.try_admin(
		"CREATE DEFERRED VIEW app::v { g: int32 } AS { FROM app::t APPLY unmanaged_probe{} WITH { drop: 2s } }",
	);

	assert!(created.is_ok(), "an unmanaged apply takes its with block untouched: {created:?}");
}

#[test]
fn a_rejected_create_registers_no_flow() {
	// Checks must refuse the view before create_flow writes, otherwise a half-built flow row is left behind.
	let db = memory();
	event_time_source(&db);

	let Err(err) = db.try_admin(NOSTATE_VIEW) else {
		panic!("a nostate apply carrying a with block must be refused at create");
	};
	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_071", "{diagnostic:?}");

	let rows: usize = db
		.query("from system::flows filter { name == 'v' }")
		.iter()
		.map(|result_set| column_values(result_set, "name").len())
		.sum();

	assert_eq!(rows, 0, "a refused create must leave no flow row, found {rows}");
}

#[test]
fn an_unmanaged_apply_with_a_window_fails_the_create() {
	// An unmanaged operator has no host seal guard, so a window on it must be refused before any flow exists.
	let db = memory();
	event_time_source(&db);

	let Err(err) = db.try_admin(
		"CREATE DEFERRED VIEW app::v { g: int32 } AS { FROM app::t APPLY unmanaged_probe{} WITH { window: tumbling, duration: 5s } }",
	) else {
		panic!("an unmanaged apply that takes no window must be refused with one");
	};

	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_067", "{diagnostic:?}");
}

fn seal_order_source(db: &TestDb) {
	// The lookup needs a partitioned event time table, otherwise the view is refused before the seal order check.
	event_time_source(db);
	db.admin(
		"CREATE TABLE app::d { g: int32, a: int32, ts: datetime } with { partition: { by: { g } }, time: event(ts) }",
	);
}

#[test]
fn an_unmanaged_apply_sealing_sooner_than_a_lookup_above_it_fails_the_create() {
	// A custom apply the check cannot see would drop rows the lookup above it still keeps.
	let db = memory();
	seal_order_source(&db);

	let Err(err) = db.try_admin(
		"CREATE DEFERRED VIEW app::v { g: int32 } AS { FROM app::t INNER LOOKUP { FROM app::d } AS x USING (g, x.g) WITH { emit: false, forget: { left: 20s } } APPLY unmanaged_probe{} WITH { drop: 10s } }",
	) else {
		panic!("an unmanaged apply sealing after 10s below a lookup sealing after 20s must be refused");
	};

	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_099", "{diagnostic:?}");
}

#[test]
fn a_lookup_sealing_sooner_than_an_unmanaged_apply_above_it_fails_the_create() {
	// The span of a custom apply must count as the upper seal too, otherwise a lookup below it drops its late rows.
	let db = memory();
	seal_order_source(&db);

	let Err(err) = db.try_admin(
		"CREATE DEFERRED VIEW app::v { g: int32 } AS { FROM app::t APPLY unmanaged_probe{} WITH { drop: 20s } INNER LOOKUP { FROM app::d } AS x USING (g, x.g) WITH { emit: false, forget: { left: 10s } } }",
	) else {
		panic!("a lookup sealing after 10s below an unmanaged apply sealing after 20s must be refused");
	};

	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_099", "{diagnostic:?}");
}

#[test]
fn an_unmanaged_apply_sealing_as_late_as_a_lookup_above_it_creates() {
	// An equal seal drops nothing the lookup keeps, so refusing it would forbid the only legal way to chain them.
	let db = memory();
	seal_order_source(&db);

	let created = db.try_admin(
		"CREATE DEFERRED VIEW app::v { g: int32 } AS { FROM app::t INNER LOOKUP { FROM app::d } AS x USING (g, x.g) WITH { emit: false, forget: { left: 10s } } APPLY unmanaged_probe{} WITH { drop: 10s } }",
	);

	assert!(created.is_ok(), "an unmanaged apply with the same seal as the lookup above must create: {created:?}");
}

fn three_lookups(first: &str, second: &str, third: &str) -> String {
	format!("CREATE DEFERRED VIEW app::v {{ g: int32 }} AS {{ FROM app::t \
		 INNER LOOKUP {{ FROM app::d }} AS x USING (g, x.g) WITH {{ emit: false, forget: {{ left: {first} }} }} \
		 INNER LOOKUP {{ FROM app::d }} AS y USING (g, y.g) WITH {{ emit: false, forget: {{ left: {second} }} }} \
		 INNER LOOKUP {{ FROM app::d }} AS z USING (g, z.g) WITH {{ emit: false, forget: {{ left: {third} }} }} \
		 MAP {{ g: g }} }}")
}

#[test]
fn a_lookup_sealing_sooner_than_one_two_steps_above_it_fails_the_create() {
	// The longest seal above must be carried past a shorter first one, otherwise the 15s lookup drops rows the 20s
	// kept.
	let db = memory();
	seal_order_source(&db);

	let Err(err) = db.try_admin(&three_lookups("10s", "20s", "15s")) else {
		panic!("a lookup sealing after 15s below one sealing after 20s must be refused");
	};

	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_099", "{diagnostic:?}");
}

#[test]
fn a_lookup_sealing_as_late_as_the_longest_one_above_it_creates() {
	// Carrying more than the longest seal above would refuse a chain that drops nothing an upper lookup keeps.
	let db = memory();
	seal_order_source(&db);

	let created = db.try_admin(&three_lookups("10s", "20s", "20s"));

	assert!(created.is_ok(), "a lookup with the longest seal above it must create: {created:?}");
}

#[test]
fn nostate_managed_and_unmanaged_probes_each_publish_takes_window_false() {
	// a mount that claimed a window would let a view give it one at create, which the mount then refuses
	let no_window = WindowRequirements {
		takes_window: false,
		kinds: &[],
		domain: WindowSizeDomain::Time,
		needs: WindowNeeds::NONE,
	};
	assert_eq!(<NostateMount<NostateProbe> as MountedOperator>::WINDOW, no_window);
	assert_eq!(<ManagedMount<ManagedProbe> as MountedOperator>::WINDOW, no_window);
	assert_eq!(<UnmanagedMount<UnmanagedProbe> as MountedOperator>::WINDOW, no_window);
}

#[test]
fn each_operator_reaches_the_library_with_its_own_class() {
	// an operator published under another class makes create check it against the wrong requirements
	let db = memory();
	let library = db.engine().operator_store();
	let published = |name: &str| library.get(name).map(|info| info.class);
	assert_eq!(published("unmanaged_probe"), Some(OperatorClass::Unmanaged));
	assert_eq!(published("managed_probe"), Some(OperatorClass::Managed));
	assert_eq!(published("nostate_probe"), Some(OperatorClass::Nostate));
}

#[reifydb_macro::operator_state]
#[derive(Clone, HeapSize)]
struct GRow {
	g: i32,
}

row!(GRow {
	g: i32
});

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
struct RankedRow {
	g: i32,
}

row!(RankedRow {
	g: i32
});

macro_rules! window_probe {
	($probe:ident, $name:literal, $kind:ty, $coord:ty, $kinds:ty, $output:ty) => {
		struct $probe;

		impl OperatorMetadata for $probe {
			const NAME: &'static str = $name;
			const VERSION: &'static str = "0.0.1";
			const DESCRIPTION: &'static str = "test-only windowed operator that emits nothing";
			const PARAMETERS: &'static [OperatorParameter] = &[];
			const INPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
			const OUTPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
			const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
		}

		impl OperatorKind for $probe {
			type Kind = $kind;
		}

		impl WindowedOperator for $probe {
			type Coord = $coord;
			type GroupKey = u32;
			type Accumulator = LastValue<i64>;
			type Output = $output;

			fn create(_: OperatorId, _: &ExtensionParams) -> Result<Self, SdkError> {
				Ok(Self)
			}

			fn coord(
				&self,
				cols: &impl ColumnsView,
				rows: &[usize],
			) -> Result<Vec<Option<$coord>>, SdkError> {
				rows.iter()
					.map(|&i| {
						cols.row(i)
							.as_ref()
							.map(|_| -> Result<Option<$coord>, SdkError> { Ok(None) })
							.transpose()
							.map(Option::flatten)
					})
					.collect()
			}

			fn extract(
				&self,
				_: &mut impl GuestContext<Windowed>,
				cols: &impl ColumnsView,
				rows: &[usize],
			) -> Result<Vec<Option<(u32, i64)>>, SdkError> {
				rows.iter()
					.map(|&i| {
						cols.row(i)
							.as_ref()
							.map(|_| -> Result<Option<(u32, i64)>, SdkError> { Ok(None) })
							.transpose()
							.map(Option::flatten)
					})
					.collect()
			}

			fn new_accumulator(&self, _: &WindowSettings<$coord>) -> LastValue<i64> {
				LastValue::default()
			}
		}

		impl Emit for $probe {
			type Kinds = $kinds;

			fn build_output(&self, _: &u32, _: WindowSpan<$coord>, _: &i64) -> Option<$output> {
				None
			}
		}
	};
}

window_probe!(TimeWindowProbe, "time_window_probe", WindowedKind, ByDateTime, NoRolling, GRow);
window_probe!(SlotWindowProbe, "slot_window_probe", WindowedKind, ByU8, NoRolling, GRow);
window_probe!(RollingProbe, "rolling_probe", WindowedKind, ByDateTime, AllKinds, GRow);
window_probe!(TopKProbe, "top_k_probe", TopKKind, ByDateTime, AllKinds, BTreeMap<u32, RankedRow>);

fn windowed_memory() -> TestDb {
	// Every window shape the create check branches on must be registered, or a skipped branch would read as a pass.
	TestDb::builder()
		.running_clock()
		.with_flow(|f| {
			f.register_operator::<NostateProbe>()
				.register_operator::<ManagedProbe>()
				.register_operator::<UnmanagedProbe>()
				.register_operator::<TimeWindowProbe>()
				.register_operator::<SlotWindowProbe>()
				.register_operator::<RollingProbe>()
				.register_operator::<TopKProbe>()
		})
		.memory()
}

fn view(name: &str, apply: &str) -> String {
	format!("CREATE DEFERRED VIEW app::{name} {{ g: int32 }} AS {{ FROM app::t APPLY {apply} }}")
}

fn refused_code(db: &TestDb, apply: &str) -> String {
	let statement = view("v", apply);
	let Err(err) = db.try_admin(&statement) else {
		panic!("the create must be refused: {statement}");
	};
	err.diagnostic().code
}

fn flow_rows(db: &TestDb, name: &str) -> usize {
	db.query(&format!("from system::flows filter {{ name == '{name}' }}"))
		.iter()
		.map(|result_set| column_values(result_set, "name").len())
		.sum()
}

fn poisoned(db: &TestDb) -> Option<String> {
	match db.get_all_component_health().remove("flow").expect("the flow subsystem is registered").status {
		HealthStatus::Degraded {
			description,
		} if description.contains("poisoned") => Some(description),
		_ => None,
	}
}

#[test]
fn a_windowed_apply_without_a_window_fails_the_create() {
	// A windowed operator with no window has nothing to bucket by, and flow start is too late to say so.
	let db = windowed_memory();
	event_time_source(&db);

	assert_eq!(refused_code(&db, "time_window_probe{}"), "FLOW_065");
}

#[test]
fn a_no_rolling_operator_on_a_rolling_window_fails_the_create() {
	// A tumbling-only operator given a rolling window would otherwise poison its flow at start.
	let db = windowed_memory();
	event_time_source(&db);

	assert_eq!(
		refused_code(&db, "time_window_probe{} WITH { window: rolling, duration: 1h, pane: 1s, drop: 2s }"),
		"FLOW_066"
	);
}

#[test]
fn a_window_on_an_operator_that_takes_none_fails_the_create() {
	// An unmanaged operator never reads a window, so accepting one would silently ignore the view's intent.
	let db = windowed_memory();
	event_time_source(&db);

	assert_eq!(refused_code(&db, "unmanaged_probe{} WITH { window: tumbling, duration: 1m }"), "FLOW_067");
}

#[test]
fn a_time_operator_given_a_slot_size_fails_the_create() {
	// A count read as a duration would size every window in the wrong unit.
	let db = windowed_memory();
	event_time_source(&db);

	assert_eq!(refused_code(&db, "time_window_probe{} WITH { window: tumbling, slots: 4, drop: 2 }"), "FLOW_068");
}

#[test]
fn a_slot_operator_given_a_duration_size_fails_the_create() {
	// A duration read as a slot count would size every window in the wrong unit.
	let db = windowed_memory();
	event_time_source(&db);

	assert_eq!(
		refused_code(&db, "slot_window_probe{} WITH { window: tumbling, duration: 1m, drop: 2s }"),
		"FLOW_069"
	);
}

#[test]
fn a_slot_operator_given_a_duration_drop_fails_the_create() {
	// A slot operator can only count late slots, so a duration drop must be refused, not truncated.
	let db = windowed_memory();
	event_time_source(&db);

	assert_eq!(refused_code(&db, "slot_window_probe{} WITH { window: tumbling, slots: 4, drop: 30s }"), "AST_005");
}

#[test]
fn a_rolling_window_without_a_pane_fails_the_create_on_a_top_k_operator() {
	// A top-k operator buckets rows by pane, so without one it fails every window at runtime.
	let db = windowed_memory();
	event_time_source(&db);

	assert_eq!(refused_code(&db, "top_k_probe{} WITH { window: rolling, duration: 1h, drop: 2s }"), "WINDOW_011");
}

#[test]
fn a_rolling_window_without_a_pane_fails_the_create_on_a_plain_operator() {
	// A plain rolling operator buckets by pane at construction, so without one its flow never starts.
	let db = windowed_memory();
	event_time_source(&db);

	assert_eq!(refused_code(&db, "rolling_probe{} WITH { window: rolling, duration: 1h, drop: 2s }"), "WINDOW_011");
}

#[test]
fn a_session_window_with_a_drop_creates() {
	// Refusing it here would split the sdk from the native session window, which honours it.
	let db = windowed_memory();
	event_time_source(&db);

	let statement = view("late_v", "time_window_probe{} WITH { window: session, gap: 10s, drop: 1ms }");
	if let Err(err) = db.try_admin(&statement) {
		panic!("a session with a drop must create: {statement}: {:?}", err.diagnostic());
	}
}

#[test]
fn a_session_window_with_no_or_zero_drop_creates() {
	// Refusing a declared zero would reject a session whose drop adds nothing to its seal.
	let db = windowed_memory();
	event_time_source(&db);

	for (name, apply) in [
		("none_v", "time_window_probe{} WITH { window: session, gap: 10s }"),
		("zero_v", "time_window_probe{} WITH { window: session, gap: 10s, drop: 0s }"),
	] {
		let statement = view(name, apply);
		if let Err(err) = db.try_admin(&statement) {
			panic!("a session with no positive drop must create: {statement}: {:?}", err.diagnostic());
		}
	}
}

#[test]
fn a_slot_operator_given_a_session_window_fails_the_create() {
	// A session needs a time gap; a slot operator that took one would fail its flow at start instead.
	let db = windowed_memory();
	event_time_source(&db);

	assert_eq!(refused_code(&db, "slot_window_probe{} WITH { window: session, gap: 10s }"), "FLOW_066");
	assert_eq!(
		refused_code(&db, "slot_window_probe{} WITH { window: session, gap: 0s }"),
		"FLOW_066",
		"the kinds check runs before the session check"
	);
}

#[test]
fn a_session_window_with_a_zero_gap_fails_the_create() {
	// A zero gap gives every session an empty span, so the create must fail before any row is published.
	let db = windowed_memory();
	event_time_source(&db);

	assert_eq!(refused_code(&db, "time_window_probe{} WITH { window: session, gap: 0s }"), "FLOW_079");
}

#[test]
fn well_formed_time_and_slot_windows_create() {
	// The window checks must not refuse a view that matches its operator exactly.
	let db = windowed_memory();
	event_time_source(&db);

	for (name, apply) in [
		("time_v", "time_window_probe{} WITH { window: tumbling, duration: 1m, drop: 2s }"),
		("slot_v", "slot_window_probe{} WITH { window: tumbling, slots: 4, drop: 2 }"),
		("top_v", "top_k_probe{} WITH { window: rolling, duration: 1h, pane: 1s, drop: 2s }"),
	] {
		let statement = view(name, apply);
		if let Err(err) = db.try_admin(&statement) {
			panic!("a well formed window must create: {statement}: {:?}", err.diagnostic());
		}
	}
}

#[test]
fn every_create_time_refusal_leaves_no_flow_and_no_poison() {
	// A refusal that still registered a flow would poison it at start, the exact failure these checks replace.
	let db = windowed_memory();
	event_time_source(&db);

	for (code, apply) in [
		("FLOW_065", "time_window_probe{}"),
		("FLOW_066", "time_window_probe{} WITH { window: rolling, duration: 1h, pane: 1s, drop: 2s }"),
		("FLOW_067", "unmanaged_probe{} WITH { window: tumbling, duration: 1m }"),
		("FLOW_068", "time_window_probe{} WITH { window: tumbling, slots: 4, drop: 2 }"),
		("FLOW_069", "slot_window_probe{} WITH { window: tumbling, duration: 1m, drop: 2s }"),
		("AST_005", "slot_window_probe{} WITH { window: tumbling, slots: 4, drop: 30s }"),
		("FLOW_071", "nostate_probe{} WITH { drop: 2s }"),
		("FLOW_072", "managed_probe{}"),
		("WINDOW_011", "top_k_probe{} WITH { window: rolling, duration: 1h, drop: 2s }"),
		("FLOW_079", "time_window_probe{} WITH { window: session, gap: 0s }"),
		("FLOW_080", "unmanaged_probe{} WITH { forget: 1h }"),
		("AST_005", "managed_probe{} WITH { drop: 2s, forget: 1s }"),
	] {
		assert_eq!(refused_code(&db, apply), code, "{apply}");
		assert_eq!(flow_rows(&db, "v"), 0, "{code}: a refused create must register no flow");
		assert_eq!(poisoned(&db), None, "{code}: a refused create must poison nothing");
	}
}

#[test]
fn a_forget_alone_creates_a_managed_apply() {
	// Forget is the bound the managed forget pass reads, so it must satisfy the create without any drop.
	let db = memory();
	event_time_source(&db);

	for (name, apply) in [
		("hour_v", "managed_probe{} WITH { forget: 1h }"),
		("zero_v", "managed_probe{} WITH { forget: 0s }"),
		("both_v", "managed_probe{} WITH { drop: 2s, forget: 1h }"),
	] {
		let statement = view(name, apply);
		if let Err(err) = db.try_admin(&statement) {
			panic!("a managed apply with a forget must create: {statement}: {:?}", err.diagnostic());
		}
	}
}

#[test]
fn a_forget_on_an_unmanaged_or_plain_windowed_apply_fails_the_create() {
	// Only managed and carry operators read forget, so any other operator must refuse it, never ignore it.
	let db = windowed_memory();
	event_time_source(&db);

	assert_eq!(refused_code(&db, "unmanaged_probe{} WITH { forget: 1h }"), "FLOW_080");
	assert_eq!(
		refused_code(&db, "time_window_probe{} WITH { window: tumbling, duration: 1m, drop: 2s, forget: 1h }"),
		"FLOW_080"
	);
}

#[test]
fn a_forget_below_the_drop_fails_the_create() {
	// A forget under the drop frees a group while a timer inside the hold can still fire for it.
	let db = memory();
	event_time_source(&db);

	assert_eq!(refused_code(&db, "managed_probe{} WITH { drop: 2s, forget: 1s }"), "AST_005");
}

struct RefusingWindowProbe;

impl OperatorMetadata for RefusingWindowProbe {
	const NAME: &'static str = "refusing_window_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test-only windowed operator whose create always refuses";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for RefusingWindowProbe {
	type Kind = WindowedKind;
}

impl WindowedOperator for RefusingWindowProbe {
	type Coord = ByDateTime;
	type GroupKey = u32;
	type Accumulator = LastValue<i64>;
	type Output = GRow;

	fn create(_: OperatorId, _: &ExtensionParams) -> Result<Self, SdkError> {
		Err(ValueError::from(CoreError::OperatorWithForgetNotSupported).into())
	}

	fn coord(&self, _: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByDateTime>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn extract(
		&self,
		_: &mut impl GuestContext<Windowed>,
		_: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(u32, i64)>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn new_accumulator(&self, _: &WindowSettings<ByDateTime>) -> LastValue<i64> {
		LastValue::default()
	}
}

impl Emit for RefusingWindowProbe {
	type Kinds = NoRolling;

	fn build_output(&self, _: &u32, _: WindowSpan<ByDateTime>, _: &i64) -> Option<GRow> {
		None
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, HeapSize)]
struct CarryRow {
	g: i32,
}

row!(CarryRow {
	g: i32
});

struct CarryProbe;

impl OperatorMetadata for CarryProbe {
	const NAME: &'static str = "carry_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test-only carry operator that emits nothing";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for CarryProbe {
	type Kind = CarryKind;
}

impl WindowedOperator for CarryProbe {
	type Coord = ByDateTime;
	type GroupKey = u32;
	type Accumulator = LastValue<i64>;
	type Output = CarryRow;

	fn create(_: OperatorId, _: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn coord(&self, _: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByDateTime>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn extract(
		&self,
		_: &mut impl GuestContext<Windowed>,
		_: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(u32, i64)>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn new_accumulator(&self, _: &WindowSettings<ByDateTime>) -> LastValue<i64> {
		LastValue::default()
	}
}

impl CarryEmit for CarryProbe {
	type Carry = i64;

	fn build_output(&self, _: &u32, _: WindowSpan<ByDateTime>, _: &i64, _: Option<&i64>) -> Option<CarryRow> {
		None
	}

	fn carry_forward(&self, value: &i64, _: Option<&i64>) -> Option<i64> {
		Some(*value)
	}
}

fn forget_memory() -> TestDb {
	TestDb::builder()
		.running_clock()
		.with_flow(|f| {
			f.register_operator::<TimeWindowProbe>()
				.register_operator::<RefusingWindowProbe>()
				.register_operator::<CarryProbe>()
		})
		.memory()
}

#[test]
fn a_windowed_driver_that_refuses_its_create_fails_the_view_create() {
	// The DDL leaves forget to each windowed driver, so a driver's own refusal must stop the view.
	let db = forget_memory();
	event_time_source(&db);

	assert_eq!(
		refused_code(&db, "refusing_window_probe{} WITH { window: tumbling, duration: 1m, drop: 2s }"),
		"FLOW_080"
	);
	assert_eq!(flow_rows(&db, "v"), 0, "a driver refusal must register no flow");
	assert_eq!(poisoned(&db), None, "a driver refusal must poison nothing");
}

#[test]
fn a_forget_on_a_carry_apply_is_refused_like_on_every_other_windowed_apply() {
	// A carry driver that accepts forget would ignore it, since a carry cell now goes with its last window.
	let db = forget_memory();
	event_time_source(&db);

	let carry = view("carry_v", "carry_probe{} WITH { window: tumbling, duration: 1m, drop: 2s, forget: 1h }");
	let Err(err) = db.try_admin(&carry) else {
		panic!("a carry apply with a forget must be refused at create: {carry}");
	};
	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_080", "{diagnostic:?}");
	assert_eq!(diagnostic.message, "this operator takes no 'forget'", "{diagnostic:?}");
	assert_eq!(diagnostic.help.as_deref(), Some(FORGET_HELP), "{diagnostic:?}");
	assert_eq!(flow_rows(&db, "carry_v"), 0, "a refused carry forget must register no flow");

	let group = "create deferred windowed view group app::grp { g: int32 } with { members: [ { view: app::g1, \
	             duration: 1m }, { view: app::g2, duration: 5m } ] } as { FROM app::t | apply carry_probe{} with \
	             { window: tumbling, drop: 2s, forget: 1h } }";
	let Err(err) = db.try_admin(group) else {
		panic!("a carry group with a forget must be refused at create: {group}");
	};
	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "FLOW_080", "{diagnostic:?}");

	assert_eq!(
		refused_code(&db, "carry_probe{} WITH { window: tumbling, duration: 1m, drop: 2s, forget: 1s }"),
		"AST_005"
	);
	assert_eq!(
		refused_code(&db, "time_window_probe{} WITH { window: tumbling, duration: 1m, drop: 2s, forget: 1h }"),
		"FLOW_080"
	);
	assert_eq!(flow_rows(&db, "v"), 0, "a refused forget must register no flow");
	assert_eq!(poisoned(&db), None, "a refused forget must poison nothing");
}

struct SlotCarryProbe;

impl OperatorMetadata for SlotCarryProbe {
	const NAME: &'static str = "slot_carry_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test-only slot carry operator that emits nothing";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = G_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for SlotCarryProbe {
	type Kind = CarryKind;
}

impl WindowedOperator for SlotCarryProbe {
	type Coord = ByU8;
	type GroupKey = u32;
	type Accumulator = LastValue<i64>;
	type Output = CarryRow;

	fn create(_: OperatorId, _: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn coord(&self, _: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByU8>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn extract(
		&self,
		_: &mut impl GuestContext<Windowed>,
		_: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(u32, i64)>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn new_accumulator(&self, _: &WindowSettings<ByU8>) -> LastValue<i64> {
		LastValue::default()
	}
}

impl CarryEmit for SlotCarryProbe {
	type Carry = i64;

	fn build_output(&self, _: &u32, _: WindowSpan<ByU8>, _: &i64, _: Option<&i64>) -> Option<CarryRow> {
		None
	}

	fn carry_forward(&self, value: &i64, _: Option<&i64>) -> Option<i64> {
		Some(*value)
	}
}

fn closing_memory() -> TestDb {
	TestDb::builder()
		.running_clock()
		.with_flow(|f| {
			f.register_operator::<CarryProbe>()
				.register_operator::<SlotCarryProbe>()
				.register_operator::<SlotWindowProbe>()
		})
		.memory()
}

#[test]
fn a_slot_carry_apply_whose_windows_nothing_closes_fails_the_create() {
	// Without drop or immutable no slot carry window ever closes, so the flow would grow state for its whole life.
	let db = closing_memory();
	event_time_source(&db);

	assert_eq!(refused_code(&db, "slot_carry_probe{} WITH { window: tumbling, slots: 10 }"), "FLOW_101");
	assert_eq!(flow_rows(&db, "v"), 0, "a refused create must register no flow");
	assert_eq!(poisoned(&db), None, "a refused create must poison nothing");
}

#[test]
fn a_slot_carry_apply_with_a_drop_or_an_immutable_creates() {
	// Either one closes windows, so refusing a flow that sets only one would reject a bounded flow.
	let db = closing_memory();
	event_time_source(&db);

	for (name, apply) in [
		("drop_v", "slot_carry_probe{} WITH { window: tumbling, slots: 10, drop: 2 }"),
		("immutable_v", "slot_carry_probe{} WITH { window: tumbling, slots: 10, immutable: 3 }"),
	] {
		let statement = view(name, apply);
		if let Err(err) = db.try_admin(&statement) {
			panic!("a slot carry that closes its windows must create: {statement}: {:?}", err.diagnostic());
		}
	}
}

#[test]
fn only_a_slot_carry_apply_is_refused_for_windows_that_nothing_closes() {
	// A time window seals with a zero drop and a plain operator keeps no carry, so refusing either rejects a sound
	// flow.
	let db = closing_memory();
	event_time_source(&db);

	for (name, apply) in [
		("time_carry_v", "carry_probe{} WITH { window: tumbling, duration: 1m }"),
		("slot_plain_v", "slot_window_probe{} WITH { window: tumbling, slots: 10 }"),
	] {
		let statement = view(name, apply);
		if let Err(err) = db.try_admin(&statement) {
			panic!("only a slot carry needs drop or immutable: {statement}: {:?}", err.diagnostic());
		}
	}
}
