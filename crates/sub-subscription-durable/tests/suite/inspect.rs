// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_testing::prelude::*;
use reifydb_value::value::{Value, identity::IdentityId};

use crate::support::{FEED, FakeDelivery, Harness, LONG_LEASE, harness, options};

fn live_columns(h: &Harness) -> [Value; 4] {
	// Read as an operator would: through RQL, so the vtable and the inspector are both on the path.
	let result_sets = h.db.query("from system::subscription::durable filter { name == 'feed' }");
	["consumer_id", "consumer_identity", "worker", "consumer_since"]
		.map(|column| result_sets[0].column(column).unwrap().next().unwrap())
}

#[test]
fn system_subscription_durable_shows_the_live_consumer() {
	// The four live columns are the only way to see who consumes a subscription right now.
	let h = harness();
	assert!(
		live_columns(&h).iter().all(|value| matches!(value, Value::None { .. })),
		"nobody consumes yet: {:?}",
		live_columns(&h)
	);

	let connection = h.connection();
	let before = h.db.engine().clock().now();
	let consuming = h
		.try_consume(
			connection,
			IdentityId::root(),
			FEED,
			"worker-7",
			options(1, LONG_LEASE),
			Arc::new(FakeDelivery::default()),
		)
		.unwrap();

	let [consumer_id, identity, worker, since] = live_columns(&h);
	assert_eq!(consumer_id, Value::Utf8("d-1".to_string()));
	assert_eq!(identity, Value::IdentityId(IdentityId::root()));
	assert_eq!(worker, Value::Utf8("worker-7".to_string()));
	match since {
		Value::DateTime(since) => assert!(since >= before, "consumer_since is the connect time"),
		other => panic!("consumer_since must be a datetime, got {other:?}"),
	}

	h.consumers.cancel(connection, &[consuming.consumer]);

	assert!(
		live_columns(&h).iter().all(|value| matches!(value, Value::None { .. })),
		"the columns go back to none after cancel: {:?}",
		live_columns(&h)
	);
}
