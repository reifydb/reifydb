// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	EmbeddedBuilder, Engine, IdentityId, Value, WithSubsystem,
	core::{
		flow::{
			dag::FlowDag,
			operator::{FlowNode, OperatorDef},
		},
		interface::catalog::{flow::OperatorId, id::object::ViewId},
	},
	testing::db::{TempDbPath, TestDb},
	transaction::transaction::Transaction,
	value::value::duration::Duration,
};
use reifydb_test_harness::assert::column_values;

use crate::flow::state::window_group::operators::{GroupCarry, GroupPlain};

mod carry_cell;
mod cell;
mod drop_cleanup;
mod operators;
mod restart;
mod rows;
mod shape;

pub const TIMEOUT: Duration = Duration::from_seconds_const(15);

pub const SIZES: [&str; 3] = ["1s", "2s", "4s"];

pub const MEMBERS: [&str; 3] = ["g1", "g2", "g4"];

pub const SINGLES: [&str; 3] = ["s1", "s2", "s4"];

#[derive(Clone, Copy, Debug)]
pub enum Kind {
	Plain,
	Carry,
	BuiltIn,
}

impl Kind {
	pub const ALL: [Kind; 3] = [Kind::Plain, Kind::Carry, Kind::BuiltIn];

	fn columns(self) -> &'static str {
		match self {
			Kind::Plain | Kind::BuiltIn => "g: int32, total: int64",
			Kind::Carry => "g: int32, total: int64, carried_in: int64",
		}
	}

	fn window(self, duration: Option<&str>) -> String {
		let duration = duration.map(|d| format!("duration: {d}, ")).unwrap_or_default();
		match self {
			Kind::Plain => {
				format!("apply group_plain{{}} with {{ window: tumbling, {duration}drop: 10s }}")
			}
			Kind::Carry => {
				format!("apply group_carry{{}} with {{ window: tumbling, {duration}drop: 10s }}")
			}
			Kind::BuiltIn => {
				format!(
					"window tumbling {{ total: math::sum(v) }} with {{ {duration}drop: 10s }} by {{ g }}"
				)
			}
		}
	}
}

fn configured<E: Engine>(builder: EmbeddedBuilder<E>) -> EmbeddedBuilder<E> {
	builder.with_flow(|f| f.register_windowed_operator::<GroupPlain>().register_carry_operator::<GroupCarry>())
}

pub fn memory() -> TestDb {
	TestDb::builder().running_clock().memory(configured)
}

pub fn sqlite_at(path: &TempDbPath) -> TestDb {
	TestDb::builder().running_clock().sqlite_at(path, configured)
}

pub fn create_input(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::t { id: int32, g: int32, v: int32, ts: datetime } with { time: event(ts) }");
}

pub fn create_group(db: &TestDb, kind: Kind, sizes: &[&str], tail: &str) {
	let members: Vec<String> = sizes
		.iter()
		.zip(MEMBERS)
		.map(|(size, view)| format!("{{ view: app::{view}, duration: {size} }}"))
		.collect();
	db.admin(&format!(
		"create deferred windowed view group app::grp {{ {} }} with {{ members: [ {} ] }} as {{ FROM app::t | {} {tail} }}",
		kind.columns(),
		members.join(", "),
		kind.window(None),
	));
}

pub fn create_singles(db: &TestDb, kind: Kind, tail: &str) {
	for (size, view) in SIZES.iter().zip(SINGLES) {
		db.admin(&format!(
			"CREATE DEFERRED VIEW app::{view} {{ {} }} AS {{ FROM app::t | {} {tail} }}",
			kind.columns(),
			kind.window(Some(size)),
		));
	}
}

pub fn view_rows(db: &TestDb, view: &str) -> Vec<String> {
	let mut rows: Vec<String> = db
		.query(&format!("FROM app::{view}"))
		.iter()
		.flat_map(|frame| frame.to_rows())
		.map(|row| {
			let kept: Vec<(String, Value)> = row
				.into_iter()
				.filter(|(name, _)| !name.starts_with('#') || name == "#rownum")
				.collect();
			format!("{kept:?}")
		})
		.collect();
	rows.sort_unstable();
	rows
}

pub fn view_id(db: &TestDb, view: &str) -> ViewId {
	let frames = db.query(&format!("FROM system::views FILTER {{ name == '{view}' }} MAP {{ id }}"));
	let values = column_values(frames.first().expect("system::views returned no frame"), "id");
	match values.as_slice() {
		[Value::Uint64(id)] => ViewId(*id),
		other => panic!("expected exactly one view named {view}, found {other:?}"),
	}
}

pub fn group_dag(db: &TestDb) -> FlowDag {
	let first_member = view_id(db, MEMBERS[0]);
	let mut txn = db.engine().begin_query(IdentityId::system()).expect("a query transaction");
	let dags = db
		.engine()
		.catalog()
		.list_flow_dags_asc(&mut Transaction::Query(&mut txn))
		.expect("the catalog lists its flow dags");
	dags.into_iter()
		.find(|dag| dag.sink_views().any(|sink| sink == first_member))
		.expect("one flow feeds the first member view")
}

pub fn window_nodes(dag: &FlowDag) -> Vec<&FlowNode> {
	let mut ids: Vec<OperatorId> = dag.get_operator_ids().collect();
	ids.sort_unstable();
	ids.iter()
		.filter_map(|id| dag.get_operator(id))
		.filter(|node| match &node.ty {
			OperatorDef::Apply {
				with,
				..
			} => with.windows.is_windowed(),
			OperatorDef::Window {
				..
			} => true,
			_ => false,
		})
		.collect()
}

pub fn sink_view_below(dag: &FlowDag, node: OperatorId) -> ViewId {
	let mut at = node;
	loop {
		let operator = dag.get_operator(&at).expect("an edge leads to a node of the same flow");
		if let OperatorDef::SinkTableView {
			view,
		} = &operator.ty
		{
			return *view;
		}
		match operator.outputs.as_slice() {
			[next] => at = *next,
			other => {
				panic!("node {at} below the window has {} children, a member tail has one", other.len())
			}
		}
	}
}
