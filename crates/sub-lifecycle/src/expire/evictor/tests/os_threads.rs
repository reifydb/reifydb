// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	sync::atomic::{AtomicBool, Ordering},
	thread::scope,
};

use super::*;

#[test]
fn series_eviction_never_loses_the_count_of_an_unchecked_bulk_landing_mid_batch() {
	let test = TestEngine::new();
	test.admin("create namespace test;");
	test.admin("create series test::s { k: int64, v: int32 } WITH { time: processing, key: k, row: { ttl: 1h } }");
	test.set_config(ConfigKey::ExpireBatchSize, Value::Uint64(50));
	test.set_config(ConfigKey::ExpireMaxBatchesPerTick, Value::Uint64(1_000));
	let expired: Vec<String> = (0..4_000).map(|k| format!("{{ k: {k}, v: 1 }}")).collect();
	test.command(&format!("INSERT test::s [{}]", expired.join(", ")));
	age_past_ttl(&test);

	let engine = test.inner().clone();
	let done = AtomicBool::new(false);
	scope(|scope| {
		scope.spawn(|| {
			let mut k = 1_000_000i64;
			while !done.load(Ordering::Acquire) && k < 1_002_000 {
				let mut builder = engine.bulk_insert_unchecked(IdentityId::system());
				builder.series("test::s").rows([params! { k: k, v: 2 }]).done();
				builder.execute().expect("the unchecked bulk commits");
				k += 1;
			}
		});
		let mut state = EvictorState::default();
		tick_now(&test, &mut state, LifecycleClass::RowTtl);
		done.store(true, Ordering::Release);
	});

	let stored = row_count(&test, "from test::s");
	assert!(stored > 0, "the racing bulk must have landed rows for the race to be checked");
	assert_eq!(
		series_metadata(&test, "s").row_count as usize,
		stored,
		"row_count must match the stored rows after eviction raced unchecked bulks"
	);
}
