// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::catalog::{id::object::ViewId, object::ObjectId};
use reifydb_runtime::context::{RuntimeContext, transaction::TransactionContext};
use reifydb_value::factory::time::at_millis;

use super::*;

const OUTPUT: ObjectId = ObjectId::View(ViewId(42));

fn system_ctx() -> Arc<TransactionContext> {
	Arc::new(TransactionContext::system(RuntimeContext::testing(0, 0)))
}

#[test]
fn a_output_watermark_round_trips_through_the_value_encoding() {
	let entry = OutputWatermarkEntry {
		output: OUTPUT,
		output_watermark: at_millis(1_700_000_000_123),
		at: CommitVersion(u64::MAX),
	};

	assert_eq!(decode(OUTPUT, &encode(&entry)).unwrap(), entry);
}

#[test]
fn a_value_of_the_wrong_width_is_rejected_rather_than_misread() {
	assert!(decode(OUTPUT, &EncodedPodRow::new(&[0u8; 8])).is_none());
	assert!(decode(OUTPUT, &EncodedPodRow::new(&[0u8; 24])).is_none());
}

#[test]
fn a_persisted_output_watermark_scans_back_out_of_a_real_store() {
	let single = SingleTransaction::testing();
	let written = vec![
		OutputWatermarkEntry {
			output: OUTPUT,
			output_watermark: at_millis(9_000),
			at: CommitVersion(10),
		},
		OutputWatermarkEntry {
			output: ObjectId::table(7),
			output_watermark: at_millis(4_000),
			at: CommitVersion(20),
		},
	];

	persist(&system_ctx(), &single, &written).unwrap();
	let mut read = hydrate(&system_ctx(), &single.read_store()).unwrap();
	read.sort_by_key(|entry| entry.at);

	assert_eq!(read, written);
}

#[test]
fn a_rewritten_output_watermark_replaces_its_predecessor_rather_than_accumulating() {
	let single = SingleTransaction::testing();

	persist(
		&system_ctx(),
		&single,
		&vec![OutputWatermarkEntry {
			output: OUTPUT,
			output_watermark: at_millis(4_000),
			at: CommitVersion(10),
		}],
	)
	.unwrap();
	persist(
		&system_ctx(),
		&single,
		&vec![OutputWatermarkEntry {
			output: OUTPUT,
			output_watermark: at_millis(9_000),
			at: CommitVersion(20),
		}],
	)
	.unwrap();

	let read = hydrate(&system_ctx(), &single.read_store()).unwrap();

	assert_eq!(read.len(), 1, "the object must hold exactly one output watermark row");
	assert_eq!(read[0].output_watermark, at_millis(9_000));
	assert_eq!(read[0].at, CommitVersion(20));
}

#[test]
fn hydrating_an_empty_store_yields_nothing_rather_than_a_spurious_epoch_entry() {
	let single = SingleTransaction::testing();

	assert!(hydrate(&system_ctx(), &single.read_store()).unwrap().is_empty());
}

#[test]
fn persisting_nothing_touches_no_transaction_at_all() {
	let single = SingleTransaction::testing();

	persist(&system_ctx(), &single, &Vec::new()).unwrap();

	assert!(hydrate(&system_ctx(), &single.read_store()).unwrap().is_empty());
}

#[test]
fn a_sweep_persists_every_published_output_watermark() {
	let single = SingleTransaction::testing();
	let output_watermarks = OutputWatermarks::default();
	output_watermarks.publish(OUTPUT, at_millis(9_000), CommitVersion(10));

	sweep(&system_ctx(), &single, &output_watermarks);

	let read = hydrate(&system_ctx(), &single.read_store()).unwrap();
	assert_eq!(read.len(), 1);
	assert_eq!(read[0].output_watermark, at_millis(9_000));
}

#[test]
fn a_quiet_interval_opens_no_commit_at_all() {
	let single = SingleTransaction::testing();
	let output_watermarks = OutputWatermarks::default();
	output_watermarks.publish(OUTPUT, at_millis(9_000), CommitVersion(10));
	sweep(&system_ctx(), &single, &output_watermarks);

	persist(
		&system_ctx(),
		&single,
		&vec![OutputWatermarkEntry {
			output: OUTPUT,
			output_watermark: at_millis(1),
			at: CommitVersion(1),
		}],
	)
	.unwrap();
	sweep(&system_ctx(), &single, &output_watermarks);

	assert_eq!(
		hydrate(&system_ctx(), &single.read_store()).unwrap()[0].output_watermark,
		at_millis(1),
		"the second sweep rewrote a row nothing had republished"
	);
}

#[test]
fn a_sweep_that_failed_to_persist_is_retried_rather_than_marked_done() {
	let output_watermarks = OutputWatermarks::default();
	output_watermarks.publish(OUTPUT, at_millis(9_000), CommitVersion(10));

	let (generation, entries) = output_watermarks.unpersisted().expect("a fresh publish must be unpersisted");
	assert_eq!(entries.len(), 1);

	assert!(output_watermarks.unpersisted().is_some(), "reading the entries must not count as persisting them");

	output_watermarks.mark_persisted(generation);
	assert!(output_watermarks.unpersisted().is_none());
}

#[test]
fn a_publish_racing_the_persist_is_swept_on_the_next_pass() {
	let single = SingleTransaction::testing();
	let output_watermarks = OutputWatermarks::default();
	output_watermarks.publish(OUTPUT, at_millis(4_000), CommitVersion(10));

	let (generation, entries) = output_watermarks.unpersisted().unwrap();
	output_watermarks.publish(OUTPUT, at_millis(9_000), CommitVersion(20));
	persist(&system_ctx(), &single, &entries).unwrap();
	output_watermarks.mark_persisted(generation);

	sweep(&system_ctx(), &single, &output_watermarks);

	assert_eq!(hydrate(&system_ctx(), &single.read_store()).unwrap()[0].output_watermark, at_millis(9_000));
}

#[test]
fn a_hydrated_output_watermark_is_never_swept_back_to_the_store_it_came_from() {
	let single = SingleTransaction::testing();
	let output_watermarks = OutputWatermarks::default();

	output_watermarks.hydrate(vec![OutputWatermarkEntry {
		output: OUTPUT,
		output_watermark: at_millis(9_000),
		at: CommitVersion(10),
	}]);
	sweep(&system_ctx(), &single, &output_watermarks);

	assert!(hydrate(&system_ctx(), &single.read_store()).unwrap().is_empty());
}

#[test]
fn a_sweep_persists_a_republish_that_lands_after_the_previous_one() {
	let single = SingleTransaction::testing();
	let output_watermarks = OutputWatermarks::default();
	output_watermarks.publish(OUTPUT, at_millis(4_000), CommitVersion(10));
	sweep(&system_ctx(), &single, &output_watermarks);

	output_watermarks.publish(OUTPUT, at_millis(9_000), CommitVersion(20));
	sweep(&system_ctx(), &single, &output_watermarks);

	let read = hydrate(&system_ctx(), &single.read_store()).unwrap();
	assert_eq!(read[0].output_watermark, at_millis(9_000));
	assert_eq!(read[0].at, CommitVersion(20));
}

#[test]
fn the_stamp_orders_lexicographically_the_same_as_numerically() {
	let low = encode(&OutputWatermarkEntry {
		output: OUTPUT,
		output_watermark: at_millis(0),
		at: CommitVersion(2),
	});
	let high = encode(&OutputWatermarkEntry {
		output: OUTPUT,
		output_watermark: at_millis(0),
		at: CommitVersion(256),
	});

	assert!(low.as_slice() < high.as_slice());
}
