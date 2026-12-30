// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{Row, RowOverlayIndex, RowSlot},
};
use reifydb_model::{
	interface::catalog::id::object::TableId,
	key::{any::TaggedKey, row::RowKey},
};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::{counting::Counters, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		blob::Blob,
		identity::IdentityId,
		row_number::RowNumber,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};
use smallvec::{SmallVec, smallvec};

use super::{Recorder, analyzer::Analyzer, report::report};
use crate::vm::{
	services::Services,
	volcano::{
		compile::{Mode, built},
		query::{Next, QueryContext, QueryNode, pull, query_budget},
	},
};

fn overlay(index: usize) -> RowSlot {
	RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap())
}

fn layout(name: &str, value_type: ValueType) -> RowLayout {
	RowLayout::new(vec![LayoutColumn {
		name: name.to_string(),
		field_type: FieldType::from(value_type),
		slot: overlay(0),
	}])
}

fn read_one(rx: &mut Transaction<'_>, row: u64) -> Result<(), ValueError> {
	rx.get(&[TaggedKey::from(RowKey::new(TableId::persistent(1), RowNumber(row)))])?;
	Ok(())
}

struct Reader {
	layout: RowLayout,
	values: Vec<Value>,
	at: usize,
}

impl Reader {
	fn new(name: &str, values: Vec<Value>) -> Box<dyn QueryNode> {
		let value_type = values[0].get_type();
		Box::new(Self {
			layout: layout(name, value_type),
			values,
			at: 0,
		})
	}
}

impl QueryNode for Reader {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		let Some(value) = self.values.get(self.at).cloned() else {
			return Ok(Next::Done);
		};
		self.at += 1;
		read_one(rx, self.at as u64)?;
		Ok(Next::Row(Row::new(SmallVec::new(), smallvec![value])))
	}

	fn describe(&self) -> (&'static str, String) {
		("Reader", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

struct Pair {
	layout: RowLayout,
	left: Box<dyn QueryNode>,
	right: Box<dyn QueryNode>,
}

impl QueryNode for Pair {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		read_one(rx, 100)?;
		let left = pull!(self.left.next(rx, ctx));
		let right = pull!(self.right.next(rx, ctx));
		Ok(left.or(right).into())
	}

	fn describe(&self) -> (&'static str, String) {
		("Pair", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.left.as_ref(), self.right.as_ref()]
	}
}

fn ints(count: i32) -> Vec<Value> {
	(0..count).map(Value::Int32).collect()
}

fn pair(left: Box<dyn QueryNode>, right: Box<dyn QueryNode>) -> Box<dyn QueryNode> {
	Box::new(Pair {
		layout: layout("v", ValueType::Int32),
		left,
		right,
	})
}

fn drain(node: &mut Box<dyn QueryNode>, counters: &Counters) -> u64 {
	let services = Services::testing();
	let mut admin = create_test_admin_transaction();
	let mut rx = Transaction::Admin(&mut admin);
	rx.attach_counters(counters.clone());
	let mut ctx = QueryContext {
		services: services.clone(),
		source: None,
		batch_size: 1024,
		params: Params::default(),
		symbols: SymbolTable::new(),
		identity: IdentityId::system(),
		memory: query_budget(&services),
		statement: rx.context().statement,
		io: None,
		returning: None,
	};
	let mut rows = 0;
	loop {
		match node.next(&mut rx, &mut ctx).expect("the node runs") {
			Next::Row(_) => rows += 1,
			Next::Done => break,
			Next::Pending(wait) => panic!("test node paused on {wait:?}"),
		}
	}
	rx.detach_counters();
	rows
}

#[test]
fn a_normal_run_builds_no_wrapper() {
	// A wrapper on a normal run would cost every query a clock read and a counter snapshot per row.
	let node = built(Reader::new("v", ints(1)), Mode::Run, true);
	assert!(node.analyzed().is_none());
}

#[test]
fn the_report_subtracts_children_from_their_parent() {
	// Self numbers must exclude the children, or a join's reads are reported twice.
	let recorder = Recorder::new(Counters::new());
	let mode = Mode::Analyze(&recorder);
	let left = built(Reader::new("v", ints(2)), mode, true);
	let right = built(Reader::new("v", ints(3)), mode, true);
	let mut root = built(pair(left, right), mode, false);

	assert_eq!(drain(&mut root, &recorder.counters), 3);
	let rows = report(root.as_ref()).expect("every node is wrapped");

	let shape: Vec<_> = rows.iter().map(|row| (row.idx, row.depth, row.parent, row.kind)).collect();
	assert_eq!(shape, vec![(0, 0, None, "Pair"), (1, 1, Some(0), "Reader"), (2, 1, Some(0), "Reader")]);
	let gets: Vec<_> = rows.iter().map(|row| (row.gets, row.total_gets)).collect();
	assert_eq!(gets, vec![(4, 9), (2, 2), (3, 3)], "the pair reads once per call, four calls");
	let calls: Vec<_> = rows.iter().map(|row| (row.calls, row.rows_out)).collect();
	assert_eq!(calls, vec![(4, 3), (4, 2), (4, 3)]);
	let own: u64 = rows.iter().map(|row| row.gets).sum();
	assert_eq!(own, recorder.counters.snapshot().keys_read(), "self numbers sum to the transaction total");
}

#[test]
fn a_child_built_without_the_wrapper_fails_the_report() {
	// A silent gap in the tree would make self numbers absorb the unwrapped child's reads.
	let recorder = Recorder::new(Counters::new());
	let mode = Mode::Analyze(&recorder);
	let left = built(Reader::new("v", ints(1)), mode, true);
	let right = Reader::new("v", ints(1));
	let root = built(pair(left, right), mode, false);

	assert!(report(root.as_ref()).is_err());
}

#[test]
fn compile_reads_land_on_the_next_built_node_only() {
	// Compile reads belong to the scan built right after them; a second node must not repeat them.
	let counters = Counters::new();
	let recorder = Recorder::new(counters.clone());
	let mut admin = create_test_admin_transaction();
	let mut rx = Transaction::Admin(&mut admin);
	rx.attach_counters(counters);
	let before = recorder.snapshot();
	read_one(&mut rx, 1).unwrap();
	read_one(&mut rx, 2).unwrap();
	recorder.book_compile(recorder.snapshot() - before);
	recorder.book_span();
	rx.detach_counters();

	let mode = Mode::Analyze(&recorder);
	let scan = built(Reader::new("v", ints(1)), mode, true);
	let other = built(Reader::new("v", ints(1)), mode, true);

	let first = scan.analyzed().unwrap();
	assert_eq!((first.compile.keys_read(), first.spans), (2, Some(1)));
	let second = other.analyzed().unwrap();
	assert_eq!((second.compile.keys_read(), second.spans), (0, None));
	recorder.finish().expect("nothing is left pending");
}

#[test]
fn compile_reads_with_no_node_to_carry_them_fail_the_run() {
	// Booked reads that never reach a node would vanish from the report without a trace.
	let recorder = Recorder::new(Counters::new());
	recorder.book_span();
	assert!(recorder.finish().is_err());
}

#[test]
fn a_scan_counts_each_change_of_partition() {
	// Partitions entered is counted on change, so returning to an earlier partition counts again.
	let recorder = Recorder::new(Counters::new());
	let blob = |byte: u8| Value::Blob(Blob::new(vec![byte]));
	let values = vec![blob(1), blob(1), blob(2), blob(1)];
	let mut scan = built(Reader::new(SystemColumn::Partitions.name(), values), Mode::Analyze(&recorder), true);

	assert_eq!(drain(&mut scan, &recorder.counters), 4);
	assert_eq!(scan.analyzed().unwrap().partitions, Some(3));
}

#[test]
fn a_node_that_is_not_a_scan_reports_no_partitions() {
	// Only scans carry the count; a none here tells the reader the column does not apply.
	let recorder = Recorder::new(Counters::new());
	let mut node = built(
		Reader::new(SystemColumn::Partitions.name(), vec![Value::Blob(Blob::new(vec![1]))]),
		Mode::Analyze(&recorder),
		false,
	);

	drain(&mut node, &recorder.counters);
	assert_eq!(node.analyzed().unwrap().partitions, None);
}

#[test]
fn an_analyze_reports_every_node_of_the_plan() {
	// The positive control for the failure test below: inline rows run and every node shows up.
	let services = Services::testing();
	let mut admin = create_test_admin_transaction();
	let mut rx = Transaction::Admin(&mut admin);
	let output = Analyzer::new(&services)
		.analyze_counted(&mut rx, "from [{a: 1}, {a: 2}] filter { a == 2 }", Params::None, Counters::new())
		.expect("the query is analyzed");

	let kinds: Vec<_> = output.rows.iter().map(|row| row.value(overlay(3))).collect();
	assert!(kinds.len() >= 2, "a filter over a source is at least two nodes, got {kinds:?}");
	assert_eq!(output.rows[0].value(overlay(5)), Value::Uint64(1), "the filter passes one row up");
}

#[test]
fn a_failed_analyze_leaves_no_counters_attached() {
	// Counters left attached would keep counting every later read of the caller's transaction.
	let services = Services::testing();
	let mut admin = create_test_admin_transaction();
	let mut rx = Transaction::Admin(&mut admin);
	let counters = Counters::new();
	let failed = Analyzer::new(&services).analyze_counted(
		&mut rx,
		"from [{a: 1}] assert { a == 2 }",
		Params::None,
		counters.clone(),
	);
	assert!(failed.is_err(), "the assert fails while the query runs");

	let after_run = counters.snapshot().keys_read();
	read_one(&mut rx, 1).unwrap();
	assert_eq!(counters.snapshot().keys_read(), after_run);
}
