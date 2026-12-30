// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::CommitVersion;
use reifydb_value::value::identity::IdentityId;

use super::*;

#[test]
fn test_convert_keeps_owner_and_view() {
	let owner = IdentityId::system();
	let mut row = durable_subscription::allocate();
	durable_subscription::set_id(&mut row, 7);
	durable_subscription::set_namespace(&mut row, 1);
	durable_subscription::set_name(&mut row, "orders_feed");
	durable_subscription::set_owner(&mut row, owner);
	durable_subscription::set_view(&mut row, 9);

	let multi = MultiVersionRow {
		key: (),
		bytes: row.freeze().into(),
		version: CommitVersion(1),
	};

	let subscription = convert_durable_subscription(multi).unwrap();
	assert_eq!(subscription.id, DurableSubscriptionId(7));
	assert_eq!(subscription.namespace, NamespaceId(1));
	assert_eq!(subscription.name, "orders_feed");
	assert_eq!(subscription.owner, owner);
	assert_eq!(subscription.view, ViewId(9));
}
