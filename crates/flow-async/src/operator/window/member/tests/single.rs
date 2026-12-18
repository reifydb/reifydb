// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::flow::OperatorId;
use reifydb_test_harness::engine::TestEngine;

use super::{drive, single_window, state_rows, txn_at};

const STATE: &[&str] = &[
	"ecfffffffffffffffe8000000000000000c4ee36ed6b37e977ffed1e541f697c59ff=010100020108180100000000000000000000020001",
	"ecfffffffffffffffe800000003b9aca00fe9b0e69d421e29e32095d9008a2c224ff=010380a8d6b9070201080e0100000000000000000000020001",
	"ecfffffffffffffffe800000104c533c00c4ee36ed6b37e977ffed1e541f697c59ff=010480f099c58904020108020100000000000000000000020001",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffff0000=05",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffff028000001087fd48400099aa06d3014798d86001c324468d497f=00",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffffd28000000000000000c4ee36ed6b37e977ffed1e541f697c59=7fffffffffffffff3b11c91294c816880012e1abe09683a6",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffffd2800000003b9aca00fe9b0e69d421e29e32095d9008a2c224=7fffffffc46535ff0164f1962bde1d61cdf6a26ff75d3ddb",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffffe77fffffefb3acc3ffc4ee36ed6b37e977ffed1e541f697c597fffffefb3acc3ff=017fffffefb3acc3ff3b11c91294c816880012e1abe09683a6",
	"ecfffffffffffffffeffffffffffffffffffffffffffffffffffffffffffffffffee=c0ac93ba87808080800100",
];

const EMITTED: &[&str] = &[
	"[Insert { post: [Row { bases: [], overlay: [Int32(1), Int128(10), Int64(1), Uint64(1), DateTime(DateTime { nanos: 10000000 }), DateTime(DateTime { nanos: 10000000 }), DateTime(DateTime { nanos: 0 })] }, Row { bases: [], overlay: [Int32(2), Int128(5), Int64(1), Uint64(2), DateTime(DateTime { nanos: 10000000 }), DateTime(DateTime { nanos: 10000000 }), DateTime(DateTime { nanos: 1000000000 })] }], origin: None }]",
	"[Update { pre: [Row { bases: [], overlay: [Int32(1), Int128(10), Int64(1), Uint64(1), DateTime(DateTime { nanos: 20000000 }), DateTime(DateTime { nanos: 20000000 }), DateTime(DateTime { nanos: 0 })] }], post: [Row { bases: [], overlay: [Int32(1), Int128(12), Int64(1), Uint64(1), DateTime(DateTime { nanos: 20000000 }), DateTime(DateTime { nanos: 20000000 }), DateTime(DateTime { nanos: 0 })] }], origin: None }]",
	"[Remove { pre: [Row { bases: [], overlay: [Int32(2), Int128(5), Int64(1), Uint64(2), DateTime(DateTime { nanos: 30000000 }), DateTime(DateTime { nanos: 30000000 }), DateTime(DateTime { nanos: 1000000000 })] }], origin: None }]",
	"[Insert { post: [Row { bases: [], overlay: [Int32(2), Int128(7), Int64(1), Uint64(3), DateTime(DateTime { nanos: 40000000 }), DateTime(DateTime { nanos: 40000000 }), DateTime(DateTime { nanos: 1000000000 })] }], origin: None }]",
	"[]",
	"[]",
	"[Insert { post: [Row { bases: [], overlay: [Int32(1), Int128(1), Int64(1), Uint64(4), DateTime(DateTime { nanos: 70000000 }), DateTime(DateTime { nanos: 70000000 }), DateTime(DateTime { nanos: 70000000000 })] }], origin: None }]",
];

#[test]
fn a_single_window_writes_the_keys_timers_and_output_it_wrote_before_member_lists() {
	// Fails when a single window leaves the node id, prefixes its timer key or stops emitting to all children.
	let engine = TestEngine::new();
	let mut txn = txn_at(&engine, 1);
	let mut operator = single_window(1, 1_000);

	let emitted = drive(&mut txn, &mut operator);

	let printed: Vec<String> = emitted
		.iter()
		.map(|step| {
			assert!(step.targets.len() <= 1, "a single window emits to all children, never to one member");
			format!("{:?}", step.target(0))
		})
		.collect();
	assert_eq!(printed, EMITTED, "the output was captured from the operator at 43a5d2acf5");
	assert_eq!(
		state_rows(&mut txn, OperatorId(1)),
		STATE,
		"state rows and wheel rows were captured from the operator at 43a5d2acf5"
	);
}
