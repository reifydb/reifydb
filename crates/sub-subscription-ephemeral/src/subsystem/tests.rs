// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_transaction_impl::multi::transaction::api::MultiStorage;

use super::*;

#[test]
fn the_reader_starts_at_the_last_appended_lsn_not_below_the_commits_it_skips() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::a { id: int32 }");
	t.command("INSERT app::a [{ id: 1 }, { id: 2 }]");
	let wal = t.inner().multi().wal().clone();
	let appended = wal.cursors().expect("commit log cursors").appended;
	assert!(appended.is_some_and(|lsn| lsn.as_u64() > 1), "precondition: the log holds several records");

	let start = released_lsn(t.inner().multi().commit_wal());

	assert_eq!(
		Some(start),
		appended,
		"the reader starts at released through, so its lsn must be the last appended one"
	);
}
