// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::{Arc, atomic::Ordering};

use reifydb_catalog::catalog::Catalog;
use reifydb_core::{common::CommitVersion, fingerprint::CompilationFingerprint};
use reifydb_routine_abi::registry::Routines;
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::util::hash::xxh3_128;

use super::{CachedPlan, Compiler};

#[test]
fn an_entry_stamped_before_the_last_catalog_change_is_not_served() {
	let t = TestEngine::new();
	t.admin("create namespace plan_cache_stamp");
	let mut q = t.inner().begin_query(TestEngine::identity()).unwrap();
	let tx = Transaction::Query(&mut q);
	let s = tx.version();
	assert!(s.0 > 1, "the snapshot must sit above the bootstrap version for an older stamp to exist");
	let compiler = Compiler::new(Catalog::testing(), Routines::empty());
	let fingerprint = CompilationFingerprint::from(xxh3_128(b"from test::t"));
	compiler.record_catalog_change(s);

	compiler.0.cache.put(
		fingerprint,
		CachedPlan {
			stamp: CommitVersion(s.0 - 1),
			plans: Arc::new(Vec::new()),
		},
	);
	assert!(
		compiler.cached(&tx, &fingerprint).is_none(),
		"an entry stamped before the last change must not be served"
	);
	assert_eq!(compiler.0.misses.load(Ordering::Relaxed), 1);
	assert_eq!(compiler.0.hits.load(Ordering::Relaxed), 0);

	compiler.0.cache.put(
		fingerprint,
		CachedPlan {
			stamp: s,
			plans: Arc::new(Vec::new()),
		},
	);
	assert!(compiler.cached(&tx, &fingerprint).is_some(), "an entry stamped at the last change must be served");
	assert_eq!(compiler.0.hits.load(Ordering::Relaxed), 1);
	assert_eq!(compiler.0.misses.load(Ordering::Relaxed), 1);
}

#[test]
fn the_last_catalog_change_never_moves_back() {
	let compiler = Compiler::new(Catalog::testing(), Routines::empty());

	compiler.record_catalog_change(CommitVersion(5));
	compiler.record_catalog_change(CommitVersion(3));

	assert_eq!(compiler.0.last_catalog_change.load(Ordering::SeqCst), 5);
}
