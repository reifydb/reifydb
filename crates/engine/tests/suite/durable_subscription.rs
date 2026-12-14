// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::{
	column::Column,
	durable_subscription::DurableSubscription,
	flow::Flow,
	id::object::NamespaceId,
	queue::Queue,
	storage::StorageId,
	view::{QueueView, View, ViewStorageKind},
};
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::Diagnostic, params::Params, value::value_type::ValueType};

const FEED: &str = "create durable subscription test::feed { id: int32, kind: utf8 } as { from test::src }";

const PLAIN: &str =
	"create deferred queue view test::plain { id: int32, kind: utf8 } with { fifo: {} } as { from test::src }";

struct Backing {
	view: Option<View>,
	queue: Option<Queue>,
	flow: Option<Flow>,
}

fn prepared() -> TestEngine {
	let t = TestEngine::new();
	t.admin("create namespace test");
	t.admin("create table test::src { id: int32, kind: utf8 } with { time: processing }");
	t
}

fn subscription(t: &TestEngine, namespace: &str, name: &str) -> Option<DurableSubscription> {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, namespace).unwrap()?;
	catalog.find_durable_subscription_by_name(&mut txn, namespace.id(), name).unwrap()
}

fn backing(t: &TestEngine, name: &str) -> Backing {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE;
	Backing {
		view: catalog.find_view_by_name(&mut txn, namespace, name).unwrap(),
		queue: catalog.find_queue_by_name(&mut txn, namespace, name).unwrap(),
		flow: catalog.find_flow_by_name(&mut txn, namespace, name).unwrap(),
	}
}

fn queue_namespace_is_empty(t: &TestEngine) -> bool {
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE;
	let views =
		catalog.list_views_all(&mut txn).unwrap().into_iter().filter(|v| v.namespace() == namespace).count();
	let queues = catalog.list_queues_in_namespace(&mut txn, namespace).unwrap().len();
	let flows = catalog.list_flows_all(&mut txn).unwrap().into_iter().filter(|f| f.namespace == namespace).count();
	views == 0 && queues == 0 && flows == 0
}

fn subscriptions(t: &TestEngine) -> usize {
	TestEngine::row_count(&t.query("from system::subscription::durable"))
}

fn policies(t: &TestEngine, name: &str) -> usize {
	TestEngine::row_count(&t.query(&format!("from system::policies filter {{ name == '{name}' }}")))
}

fn refused(t: &TestEngine, rql: &str) -> Diagnostic {
	let result = t.inner().admin_as(TestEngine::identity(), rql, Params::None);
	result.error.unwrap_or_else(|| panic!("must be refused: {rql}")).diagnostic()
}

fn names(columns: &[Column]) -> Vec<String> {
	columns.iter().map(|column| column.name.clone()).collect()
}

fn ordered_by(t: &TestEngine, with: &str) -> Option<String> {
	t.admin(&format!(
		"create durable subscription test::feed {{ id: int32, kind: utf8 }} {with} as {{ from test::src }}"
	));
	let created = subscription(t, "test", "feed").unwrap();
	let queue = backing(t, &format!("ds_{}", created.id.0)).queue.unwrap();
	let ordered_by = queue.ordered_by().map(|column| column.to_string());
	t.admin("drop durable subscription test::feed");
	ordered_by
}

#[test]
fn create_makes_the_row_and_its_queue_view_queue_and_flow_in_the_queue_namespace() {
	// A row without its backing objects, or under another name, must never exist: consume finds them by `ds_<id>`.
	let t = prepared();
	t.admin(FEED);

	let created = subscription(&t, "test", "feed").expect("the catalog row must exist");
	assert_eq!(created.owner, TestEngine::identity(), "the owner must be the identity that ran the create");

	let found = backing(&t, &format!("ds_{}", created.id.0));
	let view = found.view.expect("the queue view must exist in system::subscription::queue");
	let queue = found.queue.expect("the queue must exist in system::subscription::queue");
	assert!(found.flow.is_some(), "the flow must exist in system::subscription::queue");
	assert_eq!(created.view, view.id(), "the row must point at its own queue view");
	assert_eq!(view.storage_kind(), ViewStorageKind::Queue);
	assert_eq!(view.storage_id(), StorageId::Queue(queue.id), "the view must read the rows the queue schedules");
	assert_eq!(subscriptions(&t), 1);
}

#[test]
fn the_view_and_the_queue_end_with_change_then_source_rownum() {
	// The sink fills the last two columns by position, so another order must fail here.
	let t = prepared();
	t.admin(FEED);
	let created = subscription(&t, "test", "feed").unwrap();
	let found = backing(&t, &format!("ds_{}", created.id.0));
	let expected = vec![
		"id".to_string(),
		"kind".to_string(),
		QueueView::CHANGE_COLUMN.to_string(),
		QueueView::SOURCE_ROWNUM_COLUMN.to_string(),
	];
	let view = found.view.unwrap();
	assert_eq!(names(view.columns()), expected);
	assert_eq!(names(&found.queue.unwrap().columns), expected);
	assert_eq!(view.columns()[3].constraint.get_type(), ValueType::Uint64, "never optional, same type as #rownum");
}

#[test]
fn dispatch_defaults_to_source_rownum_and_keeps_what_is_written_out() {
	// Without the default, changes to one source row must not be assumed ordered; an empty fifo block must stay
	// unordered.
	let t = prepared();
	assert_eq!(ordered_by(&t, ""), Some("source_rownum".to_string()), "no with block");
	assert_eq!(ordered_by(&t, "with {}"), Some("source_rownum".to_string()), "empty with block");
	assert_eq!(ordered_by(&t, "with { queue: { retry: { attempts: 3 } } }"), Some("source_rownum".to_string()));
	assert_eq!(ordered_by(&t, "with { queue: { fifo: {} } }"), None, "an empty fifo block is unordered");
	assert_eq!(ordered_by(&t, "with { queue: { fifo: { ordered_by: id } } }"), Some("id".to_string()));
	assert_eq!(
		ordered_by(&t, "with { queue: { fifo: { ordered_by: source_rownum } } }"),
		Some("source_rownum".to_string()),
		"the reserved column may be named"
	);
}

#[test]
fn source_rownum_is_refused_as_a_user_column_on_a_queue_view_and_on_a_durable_subscription() {
	// A user column of that name must never reach the sink, which treats it as the durable marker.
	let t = prepared();
	for rql in [
		"create deferred queue view test::q { id: int32, source_rownum: uint64 } with { fifo: {} } as { from test::src }",
		"create durable subscription test::q { id: int32, source_rownum: uint64 } as { from test::src }",
	] {
		let error = refused(&t, rql);
		assert_eq!(error.code, "CA_132", "{rql}: {}", error.message);
		assert!(
			error.message.contains(
				"column source_rownum is reserved for the source row number of a durable subscription"
			),
			"{rql}: {}",
			error.message
		);
	}
	let error = refused(&t, "create durable subscription test::q { change: utf8 } as { from test::src }");
	assert_eq!(error.code, "CA_132", "{}", error.message);
	assert!(error.message.contains("column change is reserved"), "{}", error.message);
	assert!(subscription(&t, "test", "q").is_none());
	assert!(queue_namespace_is_empty(&t));
}

#[test]
fn a_plain_queue_view_never_gets_source_rownum() {
	// Otherwise every existing queue view changes its row shape and its sink demands #rownum.
	let t = prepared();
	t.admin(PLAIN);
	let catalog = t.inner().catalog();
	let mut query_txn = t.inner().begin_query(TestEngine::identity()).unwrap();
	let mut txn = Transaction::Query(&mut query_txn);
	let namespace = catalog.find_namespace_by_name(&mut txn, "test").unwrap().unwrap();
	let view = catalog.find_view_by_name(&mut txn, namespace.id(), "plain").unwrap().unwrap();
	let expected = vec!["id".to_string(), "kind".to_string(), QueueView::CHANGE_COLUMN.to_string()];
	assert_eq!(names(view.columns()), expected);
}

#[test]
fn a_failing_create_leaves_nothing_behind() {
	// The flow check fails after the queue and the view were written, so a partial create must roll back.
	let t = prepared();
	t.admin(PLAIN);
	let error =
		refused(&t, "create durable subscription test::feed { id: int32, kind: utf8 } as { from test::plain }");
	assert_eq!(error.code, "FLOW_040", "{}", error.message);
	assert!(subscription(&t, "test", "feed").is_none());
	assert_eq!(subscriptions(&t), 0);
	assert!(queue_namespace_is_empty(&t));
}

#[test]
fn drop_removes_the_row_the_view_the_queue_and_the_flow() {
	// An orphan view or flow must not survive: it would keep queueing items nobody can consume.
	let t = prepared();
	t.admin(FEED);
	let created = subscription(&t, "test", "feed").unwrap();

	t.admin("drop durable subscription test::feed");

	assert!(subscription(&t, "test", "feed").is_none());
	assert_eq!(subscriptions(&t), 0);
	let found = backing(&t, &format!("ds_{}", created.id.0));
	assert!(found.view.is_none(), "the queue view must be gone");
	assert!(found.queue.is_none(), "the queue must be gone");
	assert!(found.flow.is_none(), "the flow must be gone");
	assert!(queue_namespace_is_empty(&t));
	t.admin(FEED);
}

#[test]
fn drop_deletes_only_the_policies_that_target_exactly_this_subscription() {
	// A policy left behind must never re-attach to a later subscription of the same name.
	let t = prepared();
	t.admin(FEED);
	t.admin("create durable subscription policy exact on test::feed { connect: { filter { true } } }");
	t.admin("create durable subscription policy sibling on test::other { connect: { filter { true } } }");
	t.admin("create durable subscription policy wide on test { connect: { filter { true } } }");
	t.admin("create durable subscription policy global { connect: { filter { true } } }");
	t.admin("create table policy same_name on test::feed { from: { filter { true } } }");

	t.admin("drop durable subscription test::feed");

	assert_eq!(policies(&t, "exact"), 0, "the exact-target policy must go with the subscription");
	assert_eq!(policies(&t, "sibling"), 1, "another subscription's policy stays");
	assert_eq!(policies(&t, "wide"), 1, "the namespace-wide policy stays");
	assert_eq!(policies(&t, "global"), 1, "the global policy stays");
	assert_eq!(policies(&t, "same_name"), 1, "a policy of another target type stays");
}

#[test]
fn drop_view_on_the_queue_view_is_refused_and_names_the_subscription() {
	// Without the guard the subscription row would point at a view that no longer exists.
	let t = prepared();
	t.admin(FEED);
	let created = subscription(&t, "test", "feed").unwrap();
	let name = format!("ds_{}", created.id.0);

	let error = refused(&t, &format!("drop view system::subscription::queue::{name}"));

	assert_eq!(error.code, "CA_143", "{}", error.message);
	assert_eq!(error.message, format!("view '{name}' is the queue of durable subscription 'test::feed'"));
	assert_eq!(error.label.as_deref(), Some("queue of a durable subscription"));
	assert_eq!(error.help.as_deref(), Some("drop the subscription instead: drop durable subscription test::feed"));
	assert!(backing(&t, &name).view.is_some(), "the view must stay");
	assert!(subscription(&t, "test", "feed").is_some());
}

#[test]
fn only_the_durable_ddl_creates_in_the_queue_namespace() {
	// A user object named ds_<n> there must never take the name the next subscription needs.
	let t = prepared();
	for rql in [
		"create table system::subscription::queue::ds_1 { id: int32 }",
		"create queue system::subscription::queue::ds_1 { id: int32 } with { fifo: {} }",
		"create deferred view system::subscription::queue::ds_1 { id: int32 } as { from test::src }",
		"create deferred queue view system::subscription::queue::ds_1 { id: int32 } with { fifo: {} } as { from test::src }",
		"create namespace system::subscription::queue::child",
		"create durable subscription system::subscription::queue::feed { id: int32 } as { from test::src }",
	] {
		let error = refused(&t, rql);
		assert_eq!(error.code, "CA_144", "{rql}: {}", error.message);
		assert_eq!(
			error.message,
			"namespace 'system::subscription::queue' is reserved for durable subscription queues",
			"{rql}"
		);
		assert_eq!(error.label.as_deref(), Some("reserved namespace"), "{rql}");
		assert_eq!(
			error.help.as_deref(),
			Some("objects here are created by `create durable subscription`; choose a different namespace"),
			"{rql}"
		);
	}
	assert!(queue_namespace_is_empty(&t));

	t.admin(FEED);
	let created = subscription(&t, "test", "feed").unwrap();
	assert!(backing(&t, &format!("ds_{}", created.id.0)).view.is_some());
}

#[test]
fn the_queue_view_is_readable_by_name_and_no_flow_may_read_it() {
	// If the queue namespace joined the virtual-table-only list, ds_<id> could never be read.
	let t = prepared();
	t.admin(FEED);
	let created = subscription(&t, "test", "feed").unwrap();
	let name = format!("ds_{}", created.id.0);

	assert_eq!(TestEngine::row_count(&t.query(&format!("from system::subscription::queue::{name}"))), 0);

	let error = refused(
		&t,
		&format!(
			"create deferred view test::down {{ id: int32 }} as {{ from system::subscription::queue::{name} }}"
		),
	);
	assert_eq!(error.code, "FLOW_040", "{}", error.message);
}

#[test]
fn drop_namespace_cascades_to_its_durable_subscriptions() {
	// The subscription's own flow reads a table of the dropped namespace and must not block the drop or outlive it.
	let t = prepared();
	t.admin(FEED);
	t.admin("create durable subscription policy exact on test::feed { connect: { filter { true } } }");
	let created = subscription(&t, "test", "feed").unwrap();

	t.admin("drop namespace test cascade");

	assert_eq!(subscriptions(&t), 0);
	let found = backing(&t, &format!("ds_{}", created.id.0));
	assert!(found.view.is_none() && found.queue.is_none() && found.flow.is_none());
	assert!(queue_namespace_is_empty(&t));
	assert_eq!(policies(&t, "exact"), 0, "the cascade must take the exact-target policy too");
}

#[test]
fn dropping_the_namespace_of_a_source_stays_refused() {
	// A subscription in another namespace must keep its source: its flow is an outside flow.
	let t = prepared();
	t.admin("create namespace subs");
	t.admin("create durable subscription subs::feed { id: int32, kind: utf8 } as { from test::src }");
	let created = subscription(&t, "subs", "feed").unwrap();

	let error = refused(&t, "drop namespace test cascade");

	assert_eq!(error.code, "CA_034", "{}", error.message);
	assert!(error.message.contains("durable subscription `subs.feed`"), "{}", error.message);
	assert!(subscription(&t, "subs", "feed").is_some());
	assert!(backing(&t, &format!("ds_{}", created.id.0)).flow.is_some());
}

#[test]
fn a_durable_subscription_shares_its_name_with_no_other_kind() {
	// One name must resolve to one object in a namespace, whichever kind came first.
	let t = prepared();
	t.admin("create table test::taken { id: int32 }");
	let error = refused(&t, "create durable subscription test::taken { id: int32 } as { from test::src }");
	assert_eq!(error.code, "CA_137", "{}", error.message);
	assert!(error.message.ends_with("is already taken by a table"), "{}", error.message);
	assert!(queue_namespace_is_empty(&t));

	t.admin(FEED);
	let error = refused(&t, "create table test::feed { id: int32 }");
	assert_eq!(error.code, "CA_137", "{}", error.message);
	assert!(error.message.ends_with("is already taken by a durable subscription"), "{}", error.message);
}

#[test]
fn a_taken_name_is_ca_141_and_a_missing_drop_is_ca_142() {
	// Clients match on these codes, and the help must name the durable subscription statements.
	let t = prepared();
	t.admin(FEED);

	let exists = refused(&t, FEED);
	assert_eq!(exists.code, "CA_141", "{}", exists.message);
	assert_eq!(
		exists.help.as_deref(),
		Some(
			"choose a different name, drop the existing durable subscription or create it in a different namespace"
		)
	);
	assert_eq!(subscriptions(&t), 1);

	let missing = refused(&t, "drop durable subscription test::nope");
	assert_eq!(missing.code, "CA_142", "{}", missing.message);
	assert_eq!(
		missing.help.as_deref(),
		Some("ensure the durable subscription exists or create it first using `CREATE DURABLE SUBSCRIPTION`")
	);

	t.admin("drop durable subscription if exists test::nope");
	assert_eq!(subscriptions(&t), 1, "if exists on a missing name must drop nothing");
}
