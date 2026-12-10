// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_macro::catalog_shape;
use reifydb_value::value::identity::IdentityId;

catalog_shape! {
	pub(crate) durable_subscription {
		id: u64,
		namespace: u64,
		name: utf8,
		owner: IdentityId,
		view: u64,
	}

	pub(crate) durable_subscription_namespace {
		id: u64,
		name: utf8,
	}
}
