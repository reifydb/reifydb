// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeMap,
	panic::{AssertUnwindSafe, catch_unwind},
	sync::Arc,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, shape::id::RowShapeId, view::Row},
};
use reifydb_flow::txn::{Emit, FlowBatch, FlowGet, Intern, Resolve};
use reifydb_model::{
	common::TimeSource,
	flow::dag::FlowBuilder,
	interface::{
		catalog::{
			dictionary::Dictionary,
			flow::FlowId,
			id::object::{NamespaceId, TableId, ViewId},
			namespace::Namespace,
			table::Table,
			view::{TableView, View, ViewKind},
		},
		change::Diff,
	},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_testing::flow::rows::{layout_of, rows_of};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	util::cowvec::CowVec,
	value::{
		Value,
		dictionary::DictionaryId,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

use super::{Continue, LookupOutcome, LookupTarget, NoFaults, Outcome, SyncHooks, TestingTx, TestingTxn};
use crate::txn::{Changes, ClockNow, Lookup};

const VIEW: ViewId = ViewId(4);
const TABLE: TableId = TableId::persistent(5);
const SYMBOLS: DictionaryId = DictionaryId(7);

fn refused() -> ValueError {
	ValueError(Box::new(Diagnostic {
		code: "TEST_REFUSED".to_string(),
		..Default::default()
	}))
}

fn key(id: u8) -> EncodedKey {
	EncodedKey::new([id])
}

fn row(byte: u8) -> EncodedBytes {
	EncodedBytes(CowVec::new(vec![byte]))
}

fn no_rows() -> Vec<Row> {
	Vec::new()
}

fn utf8(text: &str) -> Value {
	Value::Utf8(text.to_string())
}

fn symbols() -> Dictionary {
	Dictionary {
		id: SYMBOLS,
		namespace: NamespaceId(1),
		name: "symbols".to_string(),
		value_type: ValueType::Utf8,
		id_type: ValueType::Uint16,
	}
}

fn positions() -> View {
	View::Table(TableView {
		id: VIEW,
		namespace: NamespaceId(1),
		name: "positions".to_string(),
		kind: ViewKind::Transactional,
		columns: Vec::new(),
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: Vec::new(),
		sort: Vec::new(),
	})
}

fn trades() -> Table {
	Table {
		id: TABLE,
		namespace: NamespaceId(1),
		name: "trades".to_string(),
		columns: Vec::new(),
		row_shape: RowShapeId(1),
		primary_key: None,
		partition_by: Vec::new(),
		time: TimeSource::Processing,
	}
}

fn catalog() -> TestingTx {
	let mut txn = TestingTx::default();
	txn.namespaces.insert(
		NamespaceId(1),
		Namespace::Local {
			id: NamespaceId(1),
			name: "ns".to_string(),
			local_name: "ns".to_string(),
			parent_id: NamespaceId::ROOT,
		},
	);
	txn.views.insert(VIEW, positions());
	txn.tables.insert(TABLE, trades());
	txn.dictionaries.insert(SYMBOLS, symbols());
	txn.flows.push(FlowBuilder::new(FlowId(1)).build());
	txn
}

struct RefuseWrites;

impl SyncHooks for RefuseWrites {
	fn on_write(&self, _key: &EncodedKey) -> Outcome {
		Outcome::Err(refused())
	}
}

struct RefuseEmits;

impl SyncHooks for RefuseEmits {
	fn on_emit(&self, _view: ViewId) -> Outcome {
		Outcome::Err(refused())
	}
}

struct RefuseDictionary;

impl SyncHooks for RefuseDictionary {
	fn on_intern(&self, _dictionary: DictionaryId) -> Outcome {
		Outcome::Err(refused())
	}

	fn on_resolve(&self, _dictionary: DictionaryId) -> Outcome {
		Outcome::Err(refused())
	}
}

struct AbsentLookups;

impl SyncHooks for AbsentLookups {
	fn on_lookup(&self, _target: LookupTarget) -> LookupOutcome {
		LookupOutcome::Absent
	}
}

struct RefuseLookups;

impl SyncHooks for RefuseLookups {
	fn on_lookup(&self, _target: LookupTarget) -> LookupOutcome {
		LookupOutcome::Err(refused())
	}
}

struct RecordCalls {
	seen: Mutex<Vec<u64>>,
}

impl SyncHooks for RecordCalls {
	fn on_call(&self, call: u64) -> Continue {
		self.seen.lock().push(call);
		Continue::Yes
	}
}

struct CrashAt(u64);

impl SyncHooks for CrashAt {
	fn on_call(&self, call: u64) -> Continue {
		if call == self.0 {
			Continue::Crash
		} else {
			Continue::Yes
		}
	}
}

#[test]
fn a_refused_write_returns_the_injected_error_and_leaves_the_rows_untouched() {
	let mut inner = TestingTx::default();
	inner.set(vec![key(1)], vec![row(1)]).unwrap();
	let before = inner.rows.clone();
	let mut txn = TestingTxn::over(inner, Arc::new(RefuseWrites));

	assert_eq!(txn.set(vec![key(2)], vec![row(2)]), Err(refused()));
	assert_eq!(txn.remove(vec![key(1)]), Err(refused()));

	assert_eq!(txn.txn().rows, before);
}

#[test]
fn a_refused_emit_returns_the_injected_error_and_records_no_entry_or_emission() {
	let mut txn = TestingTxn::over(TestingTx::default(), Arc::new(RefuseEmits));

	assert_eq!(txn.emit(VIEW, 0, |_| Ok(Diff::insert(no_rows()))), Err(refused()));

	assert!(txn.txn().entries.is_empty());
	assert!(txn.txn().emitted.is_empty());
}

#[test]
fn a_refused_intern_adds_no_value_and_a_refused_resolve_returns_the_injected_error() {
	let mut inner = TestingTx::default();
	let sol = inner.intern(&symbols(), &[utf8("sol")]).unwrap()[0];
	let mut txn = TestingTxn::over(inner, Arc::new(RefuseDictionary));

	assert_eq!(txn.intern(&symbols(), &[utf8("eth")]), Err(refused()));
	assert_eq!(txn.resolve(&symbols(), &[sol]), Err(refused()));

	assert_eq!(txn.txn().dictionary_values, BTreeMap::from([(SYMBOLS, vec![utf8("sol")])]));
}

#[test]
fn an_absent_flows_lookup_hides_the_flows_the_inner_transaction_holds() {
	let mut txn = TestingTxn::over(catalog(), Arc::new(AbsentLookups));

	let flows = txn.transactional_flows().unwrap();

	assert!(flows.is_empty());
	assert_eq!(txn.txn().flows.len(), 1);
}

#[test]
fn a_refused_lookup_returns_the_injected_error_for_every_target() {
	let mut txn = TestingTxn::over(TestingTx::default(), Arc::new(RefuseLookups));

	assert_eq!(txn.transactional_flows().unwrap_err(), refused());
	assert_eq!(txn.view(VIEW), Err(refused()));
	assert_eq!(txn.table(TABLE), Err(refused()));
	assert_eq!(txn.dictionary(SYMBOLS), Err(refused()));
}

#[test]
#[should_panic(expected = "lookup of view 4 cannot be absent")]
fn an_absent_view_lookup_is_an_invariant_breach_and_panics() {
	let mut txn = TestingTxn::over(catalog(), Arc::new(AbsentLookups));

	let _ = txn.view(VIEW);
}

#[test]
fn only_set_remove_emit_and_intern_count_as_calls() {
	let hooks = Arc::new(RecordCalls {
		seen: Mutex::new(Vec::new()),
	});
	let mut txn = TestingTxn::over(catalog(), hooks.clone());

	txn.get(&[key(1)]).unwrap();
	txn.set(vec![key(1)], vec![row(1)]).unwrap();
	txn.remove(vec![key(1)]).unwrap();
	txn.emit(VIEW, 0, |_| Ok(Diff::insert(no_rows()))).unwrap();
	let sol = txn.intern(&symbols(), &[utf8("sol")]).unwrap()[0];
	txn.resolve(&symbols(), &[sol]).unwrap();
	txn.transactional_flows().unwrap();
	txn.view(VIEW).unwrap();
	txn.table(TABLE).unwrap();
	txn.dictionary(SYMBOLS).unwrap();
	txn.cursor();
	txn.entries_from(0);
	txn.set_cursor(1);
	txn.now();

	assert_eq!(txn.calls(), 4);
	assert_eq!(*hooks.seen.lock(), vec![1, 2, 3, 4]);
}

#[test]
fn a_crash_at_the_third_call_keeps_the_first_two_writes_and_stops_before_the_third() {
	let mut txn = TestingTxn::over(TestingTx::default(), Arc::new(CrashAt(3)));

	let payload = catch_unwind(AssertUnwindSafe(|| {
		txn.set(vec![key(1)], vec![row(1)]).unwrap();
		txn.set(vec![key(2)], vec![row(2)]).unwrap();
		txn.set(vec![key(3)], vec![row(3)]).unwrap();
	}))
	.unwrap_err();

	assert_eq!(payload.downcast_ref::<String>().map(String::as_str), Some("simulated crash at call 3"));
	assert!(txn.txn().rows.contains_key(&key(1)));
	assert!(txn.txn().rows.contains_key(&key(2)));
	assert!(!txn.txn().rows.contains_key(&key(3)));
	assert_eq!(txn.calls(), 3);
}

#[test]
fn no_faults_over_a_memory_transaction_behaves_exactly_like_the_bare_memory_transaction() {
	let mut bare = catalog();
	let mut txn = TestingTxn::over(catalog(), Arc::new(NoFaults));
	let layout = layout_of(&[("qty", TypeSpec::bare(ValueType::Int64))]);
	let diff = Diff::insert(rows_of(&layout, vec![vec![("qty", Value::Int64(10))]]));

	assert_eq!(txn.get(&[key(1)]), bare.get(&[key(1)]));
	assert_eq!(txn.set(vec![key(1)], vec![row(1)]), bare.set(vec![key(1)], vec![row(1)]));
	assert_eq!(txn.remove(vec![key(1)]), bare.remove(vec![key(1)]));
	assert_eq!(txn.emit(VIEW, 1, |_| Ok(diff.clone())), bare.emit(VIEW, 1, |_| Ok(diff)));
	let sol = txn.intern(&symbols(), &[utf8("sol")]);
	let bare_sol = bare.intern(&symbols(), &[utf8("sol")]);
	assert_eq!(sol, bare_sol);
	assert_eq!(txn.resolve(&symbols(), &[sol.unwrap()[0]]), bare.resolve(&symbols(), &[bare_sol.unwrap()[0]]));
	assert_eq!(txn.transactional_flows(), bare.transactional_flows());
	assert_eq!(txn.view(VIEW), bare.view(VIEW));
	assert_eq!(txn.table(TABLE), bare.table(TABLE));
	assert_eq!(txn.dictionary(SYMBOLS), bare.dictionary(SYMBOLS));
	assert_eq!(txn.cursor(), bare.cursor());
	assert_eq!(txn.entries_from(0), bare.entries_from(0));
	txn.set_cursor(1);
	bare.set_cursor(1);
	assert_eq!(txn.now(), bare.now());

	assert_eq!(txn.txn().rows, bare.rows);
	assert_eq!(txn.txn().entries, bare.entries);
	assert_eq!(txn.txn().emitted, bare.emitted);
	assert_eq!(txn.txn().cursor, bare.cursor);
	assert_eq!(txn.txn().dictionary_values, bare.dictionary_values);
	assert_eq!(txn.txn().flows, bare.flows);
	assert_eq!(txn.calls(), 4);
}
