// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{
	catalog::{durable_subscription::DurableSubscriptionToCreate, name::QualifiedName},
	error::kind::NameKind,
};
use reifydb_model::interface::catalog::id::object::{NamespaceId, ViewId};
use reifydb_testing::engine::TestEngine;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{fragment::Fragment, value::identity::IdentityId};

#[test]
fn a_table_cannot_take_the_name_of_a_durable_subscription() {
	// Names are unique across kinds in a namespace: a table under a subscription's name would make `ns::feed`
	// ambiguous.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let namespace = create_namespace(&t, "ds_clash_a");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	catalog.create_durable_subscription(&mut txn, id, mk_subscription(namespace, "feed")).unwrap();
	txn.commit().unwrap();

	let err = t.admin_err("CREATE TABLE ds_clash_a::feed { id: int32 }");
	assert!(err.contains("CA_137"), "{err}");
	assert!(err.contains("already taken by a durable subscription"), "{err}");

	t.admin("CREATE TABLE ds_clash_a::other { id: int32 }");
}

#[test]
fn a_durable_subscription_cannot_take_the_name_of_a_table() {
	// The create path asks for the name as a durable subscription: a table holding it must refuse, a free name must
	// pass.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let namespace = create_namespace(&t, "ds_clash_b");
	t.admin("CREATE TABLE ds_clash_b::orders { id: int32 }");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let taken = Fragment::internal("orders");
	let err = catalog
		.reject_name_taken(
			&mut Transaction::Admin(&mut txn),
			QualifiedName {
				namespace,
				name: &taken,
			},
			NameKind::DurableSubscription,
		)
		.unwrap_err();
	let diagnostic = err.diagnostic();
	assert_eq!(diagnostic.code, "CA_137");
	assert!(diagnostic.message.contains("already taken by a table"), "{}", diagnostic.message);

	let free = Fragment::internal("feed");
	catalog.reject_name_taken(
		&mut Transaction::Admin(&mut txn),
		QualifiedName {
			namespace,
			name: &free,
		},
		NameKind::DurableSubscription,
	)
	.unwrap();
}

#[test]
fn a_durable_subscription_name_does_not_clash_with_itself() {
	// The holder check skips the kind being created, otherwise the create path could never report its own
	// already-exists error.
	let t = TestEngine::new();
	let catalog = t.catalog();
	let namespace = create_namespace(&t, "ds_clash_c");

	let mut txn = t.begin_admin(IdentityId::system()).unwrap();
	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	catalog.create_durable_subscription(&mut txn, id, mk_subscription(namespace, "feed")).unwrap();

	let name = Fragment::internal("feed");
	catalog.reject_name_taken(
		&mut Transaction::Admin(&mut txn),
		QualifiedName {
			namespace,
			name: &name,
		},
		NameKind::DurableSubscription,
	)
	.unwrap();

	let id = catalog.next_durable_subscription_id(&mut txn).unwrap();
	let err = catalog.create_durable_subscription(&mut txn, id, mk_subscription(namespace, "feed")).unwrap_err();
	assert_eq!(err.diagnostic().code, "CA_141");
}

fn create_namespace(t: &TestEngine, name: &str) -> NamespaceId {
	t.admin(&format!("CREATE NAMESPACE {name}"));
	let mut probe = t.begin_admin(IdentityId::system()).unwrap();
	t.catalog().find_namespace_by_name(&mut Transaction::Admin(&mut probe), name).unwrap().unwrap().id()
}

fn mk_subscription(namespace: NamespaceId, name: &str) -> DurableSubscriptionToCreate {
	DurableSubscriptionToCreate {
		name: Fragment::internal(name),
		namespace,
		owner: IdentityId::root(),
		view: ViewId(77),
	}
}
