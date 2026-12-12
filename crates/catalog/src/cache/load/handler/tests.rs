// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::common::CommitVersion;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::value::sumtype::{SumTypeId, VariantRef};

use super::*;
use crate::{
	cache::load::CatalogCacheLoader,
	test_utils::{create_handler, create_namespace, ensure_test_namespace},
};

#[test]
fn handlers_in_the_store_are_rebuilt_into_a_fresh_cache() {
	let mut txn = create_test_admin_transaction();
	ensure_test_namespace(&mut txn);
	create_namespace(&mut txn, "namespace_one");

	let variant = VariantRef {
		sumtype_id: SumTypeId(0),
		variant_tag: 0,
	};
	let created = create_handler(&mut txn, "namespace_one", "on_order_placed", variant, "");

	let catalog = CatalogCache::new();
	CatalogCacheLoader::load_all(&mut Transaction::Admin(&mut txn), &catalog).unwrap();

	assert_eq!(
		catalog.find_handler_by_name_at(created.namespace, "on_order_placed", CommitVersion(u64::MAX))
			.map(|h| h.id),
		Some(created.id),
		"a handler committed to the store was not rebuilt into the cache at boot, so it can never be dropped by name"
	);
}
