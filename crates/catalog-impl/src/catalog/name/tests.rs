// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use reifydb_catalog_api::{
	catalog::{
		binding::BindingToCreate,
		dictionary::DictionaryToCreate,
		flow::FlowToCreate,
		handler::HandlerToCreate,
		procedure::ProcedureToCreate,
		queue::QueueToCreate,
		relationship::RelationshipToCreate,
		series::SeriesToCreate,
		table::TableToCreate,
		test::TestToCreate,
		view::{ViewStorage, ViewToCreate},
	},
	error::kind::NameKind,
};
use reifydb_model::{
	common::TimeSource,
	flow::dag::FlowDag,
	interface::catalog::{
		binding::{BindingFormat, BindingProtocol},
		id::{
			column::ColumnId,
			durability::Durability,
			object::{NamespaceId, TableId},
		},
		procedure::{RqlTrigger, RunAs},
		queue::{QueueDispatch, QueueDone, QueueRetry},
		relationship::RelationshipCardinality,
		series::{SeriesKey, TimestampPrecision},
		view::View,
	},
};
use reifydb_testing::engine::create_test_admin_transaction;
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		sumtype::{SumTypeId, VariantRef},
		value_type::ValueType,
	},
};

use super::{NameAllowed, QualifiedName};
use crate::{
	cache::CatalogCache,
	catalog::CatalogImpl,
	test_utils::{
		create_flow, create_namespace, create_ringbuffer, create_sink, create_source, create_sumtype,
		create_table, create_view,
	},
};

fn assert_taken_by(result: Result<impl Debug, ValueError>, kind: &str) {
	let err = result.expect_err("the create under a taken name must be refused");
	assert_eq!(err.code, "CA_137", "{}", err.message);
	assert!(err.message.ends_with(&format!("is already taken by a {kind}")), "{}", err.message);
}

fn bare_flow(
	catalog: &CatalogImpl,
	txn: &mut AdminTransaction,
	namespace: NamespaceId,
	name: &str,
	allowed: NameAllowed,
) -> Result<(), ValueError> {
	let id = catalog.next_flow_id(txn)?;
	catalog.create_flow(
		txn,
		FlowToCreate {
			name: Fragment::internal(name),
			namespace,
			allowed,
		},
		FlowDag::builder(id).build(),
	)?;
	Ok(())
}

fn rql_procedure(name: &str, namespace: NamespaceId) -> ProcedureToCreate {
	ProcedureToCreate::Rql {
		name: Fragment::internal(name),
		namespace,
		params: vec![],
		return_type: None,
		body: "\"A\"".to_string(),
		trigger: RqlTrigger::Call,
		run_as: RunAs::Caller,
	}
}

fn table_to_create(name: &str, namespace: NamespaceId) -> TableToCreate {
	TableToCreate {
		name: Fragment::internal(name),
		namespace,
		columns: vec![],
		primary_key_columns: None,
		partition_by: vec![],
		time: TimeSource::Processing,
		durability: Durability::Persistent,
	}
}

fn handler_variant() -> VariantRef {
	VariantRef {
		sumtype_id: SumTypeId(0),
		variant_tag: 0,
	}
}

fn make_first(kind: &str, catalog: &CatalogImpl, txn: &mut AdminTransaction, namespace: NamespaceId) {
	match kind {
		"table" => {
			create_table(txn, "test", "x", &[]);
		}
		"ring buffer" => {
			create_ringbuffer(txn, "test", "x", 4, &[]);
		}
		"view" => {
			create_view(txn, "test", "x", &[]);
		}
		"enum or event" => {
			create_sumtype(txn, "test", "x", vec![]);
		}
		"handler" => {
			catalog.create_handler(
				txn,
				HandlerToCreate {
					name: Fragment::internal("x"),
					namespace,
					variant: handler_variant(),
					body_source: String::new(),
				},
			)
			.expect("the first object is created");
		}
		"sink" => {
			create_sink(txn, "test", "x", "postgres");
		}
		"source" => {
			create_source(txn, "test", "x", "postgres");
		}
		"namespace" => {
			create_namespace(txn, "test::x");
		}
		"dictionary" => {
			catalog.create_dictionary(
				txn,
				DictionaryToCreate {
					name: Fragment::internal("x"),
					namespace,
					value_type: ValueType::Utf8,
					id_type: ValueType::Uint32,
				},
			)
			.expect("the first object is created");
		}
		"series" => {
			catalog.create_series(
				txn,
				SeriesToCreate {
					name: Fragment::internal("x"),
					namespace,
					columns: vec![],
					tag: None,
					key: SeriesKey::DateTime {
						column: "ts".to_string(),
						precision: TimestampPrecision::Millisecond,
					},
					partition_by: vec![],
					time: TimeSource::Processing,
					encoding: None,
					durability: Durability::Persistent,
				},
			)
			.expect("the first object is created");
		}
		"queue" => {
			catalog.create_queue(
				txn,
				QueueToCreate {
					name: Fragment::internal("x"),
					namespace,
					columns: vec![],
					partition_by: vec![],
					dispatch: QueueDispatch::Fifo {
						ordered_by: None,
					},
					deduplicate: None,
					done: QueueDone::default(),
					retry: QueueRetry::default(),
					time: TimeSource::Processing,
				},
			)
			.expect("the first object is created");
		}
		"procedure" => {
			catalog.create_procedure(txn, rql_procedure("x", namespace))
				.expect("the first object is created");
		}
		"test" => {
			catalog.create_test(
				txn,
				TestToCreate {
					name: Fragment::internal("x"),
					namespace,
					cases: None,
					body: "CALL test::p()".to_string(),
				},
			)
			.expect("the first object is created");
		}
		"binding" => {
			let p = catalog
				.create_procedure(txn, rql_procedure("p", namespace))
				.expect("the procedure is created");
			catalog.create_binding(
				txn,
				BindingToCreate {
					namespace,
					name: "x".to_string(),
					procedure: p.id(),
					protocol: BindingProtocol::Grpc {
						name: "x_g".to_string(),
					},
					format: BindingFormat::Json,
				},
			)
			.expect("the first object is created");
		}
		other => panic!("no recipe for kind {other}"),
	}
}

#[test]
fn a_bare_flow_under_a_taken_name_is_refused() {
	for kind in [
		"table",
		"ring buffer",
		"view",
		"dictionary",
		"series",
		"queue",
		"enum or event",
		"procedure",
		"handler",
		"sink",
		"source",
		"test",
		"binding",
		"namespace",
	] {
		let mut txn = create_test_admin_transaction();
		let namespace = create_namespace(&mut txn, "test");
		let catalog = CatalogImpl::new(CatalogCache::new());
		make_first(kind, &catalog, &mut txn, namespace.id());

		let result = bare_flow(&catalog, &mut txn, namespace.id(), "x", NameAllowed::default());

		assert_taken_by(result, kind);
		assert!(
			catalog.find_flow_by_name(&mut Transaction::Admin(&mut txn), namespace.id(), "x")
				.unwrap()
				.is_none(),
			"no flow x may exist after the refusal, first kind {kind}"
		);
	}
}

#[test]
fn a_flow_passes_only_its_named_partner() {
	let mut txn = create_test_admin_transaction();
	let namespace = create_namespace(&mut txn, "test");
	let catalog = CatalogImpl::new(CatalogCache::new());
	let v = create_view(&mut txn, "test", "v", &[]);
	let w = create_view(&mut txn, "test", "w", &[]);
	let wrong_view = NameAllowed {
		view: Some(w.id()),
		..NameAllowed::default()
	};
	assert_taken_by(bare_flow(&catalog, &mut txn, namespace.id(), "v", wrong_view), "view");
	let right_view = NameAllowed {
		view: Some(v.id()),
		..NameAllowed::default()
	};
	bare_flow(&catalog, &mut txn, namespace.id(), "v", right_view).expect("the flow of view v is let in");

	let mut txn = create_test_admin_transaction();
	let namespace = create_namespace(&mut txn, "test");
	let child = create_namespace(&mut txn, "test::c");
	let other = create_namespace(&mut txn, "other");
	let wrong_namespace = NameAllowed {
		namespace: Some(other.id()),
		..NameAllowed::default()
	};
	assert_taken_by(bare_flow(&catalog, &mut txn, namespace.id(), "c", wrong_namespace), "namespace");
	let right_namespace = NameAllowed {
		namespace: Some(child.id()),
		..NameAllowed::default()
	};
	bare_flow(&catalog, &mut txn, namespace.id(), "c", right_namespace).expect("the flow of namespace c is let in");

	let mut txn = create_test_admin_transaction();
	let namespace = create_namespace(&mut txn, "test");
	let queue = catalog
		.create_queue(
			&mut txn,
			QueueToCreate {
				name: Fragment::internal("q"),
				namespace: namespace.id(),
				columns: vec![],
				partition_by: vec![],
				dispatch: QueueDispatch::Fifo {
					ordered_by: None,
				},
				deduplicate: None,
				done: QueueDone::default(),
				retry: QueueRetry::default(),
				time: TimeSource::Processing,
			},
		)
		.expect("the queue is created");
	let view: View = catalog
		.create_deferred_view(
			&mut txn,
			ViewToCreate {
				name: Fragment::internal("q"),
				namespace: namespace.id(),
				columns: vec![],
				storage: ViewStorage::Queue {
					queue: queue.id,
					partition_by: vec![],
				},
				sort: vec![],
			},
		)
		.expect("the queue view is created over its own queue");
	let view_only = NameAllowed {
		view: Some(view.id()),
		..NameAllowed::default()
	};
	assert_taken_by(bare_flow(&catalog, &mut txn, namespace.id(), "q", view_only), "queue");
}

#[test]
fn a_flow_name_is_refused_for_a_table() {
	let mut txn = create_test_admin_transaction();
	let namespace = create_namespace(&mut txn, "test");
	create_flow(&mut txn, "test", "x");

	let result = CatalogImpl::new(CatalogCache::new()).create_table(&mut txn, table_to_create("x", namespace.id()));

	assert_taken_by(result, "flow");
}

#[test]
fn a_handler_name_is_refused_for_a_table_but_not_for_a_procedure() {
	let mut txn = create_test_admin_transaction();
	let namespace = create_namespace(&mut txn, "test");
	let catalog = CatalogImpl::new(CatalogCache::new());
	catalog.create_handler(
		&mut txn,
		HandlerToCreate {
			name: Fragment::internal("x"),
			namespace: namespace.id(),
			variant: handler_variant(),
			body_source: String::new(),
		},
	)
	.expect("the first handler is created");

	assert_taken_by(catalog.create_table(&mut txn, table_to_create("x", namespace.id())), "handler");
	catalog.create_procedure(&mut txn, rql_procedure("x", namespace.id()))
		.expect("a handler's procedure shares its name");

	let second = create_namespace(&mut txn, "second");
	create_table(&mut txn, "second", "y", &[]);
	let result = catalog.create_handler(
		&mut txn,
		HandlerToCreate {
			name: Fragment::internal("y"),
			namespace: second.id(),
			variant: handler_variant(),
			body_source: String::new(),
		},
	);
	assert_taken_by(result, "table");
}

#[test]
fn a_flow_name_is_refused_for_a_transactional_view() {
	let mut txn = create_test_admin_transaction();
	let namespace = create_namespace(&mut txn, "test");
	create_flow(&mut txn, "test", "x");
	let result = CatalogImpl::new(CatalogCache::new()).create_transactional_view(
		&mut txn,
		ViewToCreate {
			name: Fragment::internal("x"),
			namespace: namespace.id(),
			columns: vec![],
			storage: ViewStorage::default(),
			sort: vec![],
		},
	);
	assert_taken_by(result, "flow");
}

#[test]
fn the_subscription_queue_namespace_refuses_a_name_without_the_durable_allowance() {
	let catalog = CatalogImpl::new(CatalogCache::new());
	let mut txn = create_test_admin_transaction();
	let name = Fragment::internal("ds_1");
	let err = catalog
		.reject_name_taken(
			&mut Transaction::Admin(&mut txn),
			QualifiedName {
				namespace: NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE,
				name: &name,
			},
			NameKind::Table,
		)
		.expect_err("a plain create in the queue namespace must be refused");
	assert_eq!(err.code, "CA_149", "{}", err.message);
	assert_eq!(err.message, "namespace 'system::subscription::queue' is reserved for the engine");
}

#[test]
fn a_relationship_in_the_subscription_queue_namespace_is_refused() {
	let catalog = CatalogImpl::new(CatalogCache::new());
	let mut txn = create_test_admin_transaction();
	let err = catalog
		.create_relationship(
			&mut txn,
			RelationshipToCreate {
				name: Fragment::internal("r"),
				namespace: NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE,
				source: TableId::persistent(1).into(),
				source_column: ColumnId(1),
				target: TableId::persistent(2).into(),
				target_column: ColumnId(2),
				junction: None,
				cardinality: RelationshipCardinality::ManyToOne,
			},
		)
		.expect_err("a relationship in the queue namespace must be refused");
	assert_eq!(err.code, "CA_149", "{}", err.message);
}
