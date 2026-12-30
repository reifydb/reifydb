// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_flow_async::transaction::output_watermark::*;
use reifydb_model::{
	common::CommitVersion,
	interface::catalog::{id::object::ViewId, object::ObjectId},
};
use reifydb_transaction_api::watermark::WatermarkValue;
use reifydb_value::factory::time::at_millis;

const OUTPUT: ObjectId = ObjectId::View(ViewId(42));

fn entry(output_watermark: i64, at: u64) -> (ObjectId, Published) {
	(
		OUTPUT,
		Published {
			output_watermark: at_millis(output_watermark),
			at: CommitVersion(at),
		},
	)
}

#[test]
fn a_lower_publish_never_regresses_the_output_watermark_or_its_stamp() {
	// A regression re-opens a sealed window, and a rejected publish must never raise the stamp.
	let output_watermarks = OutputWatermarks::default();

	output_watermarks.publish(OUTPUT, at_millis(5_000), CommitVersion(10));
	output_watermarks.publish(OUTPUT, at_millis(3_000), CommitVersion(20));

	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(30)), PublishedWatermark::Visible(at_millis(5_000)));
	assert_eq!(
		output_watermarks.resolve(OUTPUT, CommitVersion(15)),
		PublishedWatermark::Visible(at_millis(5_000)),
		"the rejected publish must not have carried its stamp forward"
	);
}

#[test]
fn a_output_watermark_published_at_the_readers_own_version_is_withheld() {
	// At an equal version nothing orders producer before consumer, so folding it seals early.
	let output_watermarks = OutputWatermarks::default();

	output_watermarks.publish(OUTPUT, at_millis(5_000), CommitVersion(10));

	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(10)), PublishedWatermark::Withheld);
	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(11)), PublishedWatermark::Visible(at_millis(5_000)));
}

#[test]
fn a_withheld_output_watermark_never_reads_as_one_that_was_never_published() {
	// A tie is routine, so conflating the two makes the unpublished-source warning pure noise.
	let output_watermarks = OutputWatermarks::default();

	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(10)), PublishedWatermark::Unpublished);

	output_watermarks.publish(OUTPUT, at_millis(5_000), CommitVersion(10));

	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(10)), PublishedWatermark::Withheld);
}

#[test]
fn an_object_that_never_published_stays_distinguishable_from_one_that_published_the_epoch() {
	// Collapsing the two into zero is exactly why the pin warning cannot fire when stale.
	let output_watermarks = OutputWatermarks::default();

	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(10)), PublishedWatermark::Unpublished);

	output_watermarks.publish(OUTPUT, at_millis(0), CommitVersion(1));

	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(10)), PublishedWatermark::Visible(at_millis(0)));
}

#[test]
fn a_published_entry_is_reported_for_persistence_at_the_stamp_it_was_published_with() {
	// A sweep writes whatever entries() reports, so a wrong stamp resurrects a stale output watermark on restart.
	let output_watermarks = OutputWatermarks::default();

	assert!(output_watermarks.map().entries().is_empty());

	output_watermarks.publish(OUTPUT, at_millis(5_000), CommitVersion(10));
	assert_eq!(output_watermarks.map().entries(), vec![entry(5_000, 10)]);

	output_watermarks.publish(OUTPUT, at_millis(9_000), CommitVersion(20));
	assert_eq!(output_watermarks.map().entries(), vec![entry(9_000, 20)]);
}

#[test]
fn a_hydrated_entry_is_readable_but_never_needs_persisting() {
	// Hydrated rows are already in the store, so counting them as unpersisted rewrites them on every restart.
	let output_watermarks = OutputWatermarks::default();

	output_watermarks.hydrate(vec![entry(5_000, 10)]);

	assert_eq!(output_watermarks.map().entries(), vec![entry(5_000, 10)]);
	assert!(output_watermarks.map().unpersisted().is_none());
	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(11)), PublishedWatermark::Withheld);
}

#[test]
fn a_publish_that_changes_nothing_needs_no_persisting() {
	// A rejected publish must not count as unpersisted, otherwise an idle flow rewrites every entry each sweep.
	let output_watermarks = OutputWatermarks::default();

	output_watermarks.publish(OUTPUT, at_millis(5_000), CommitVersion(10));
	let (generation, _, _) = output_watermarks.map().unpersisted().expect("a publish must be unpersisted");
	output_watermarks.map().mark_persisted(generation, &[]);

	output_watermarks.publish(OUTPUT, at_millis(3_000), CommitVersion(20));

	assert!(
		output_watermarks.map().unpersisted().is_none(),
		"a rejected lower publish changed no entry, so the next sweep must have nothing to write"
	);

	output_watermarks.publish(OUTPUT, at_millis(6_000), CommitVersion(30));

	assert!(
		output_watermarks.map().unpersisted().is_some(),
		"a publish that raises the entry must still be swept, or a restart resumes at a stale watermark"
	);
}

#[test]
fn a_hydrated_output_watermark_is_never_foldable_before_its_producer_publishes() {
	// The rows justifying a persisted output watermark can be lost with the commit buffer, so folding it
	// unpublished seals a window early.
	let output_watermarks = OutputWatermarks::default();

	output_watermarks.hydrate(vec![entry(9_000, 10)]);

	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(u64::MAX)), PublishedWatermark::Withheld);
}

#[test]
fn maximum_wins_resumes_once_a_hydrated_entry_has_been_superseded() {
	// Superseding must apply exactly once, otherwise every later publish overwrites a higher live output watermark.
	let output_watermarks = OutputWatermarks::default();

	output_watermarks.hydrate(vec![entry(9_000, 10)]);
	output_watermarks.publish(OUTPUT, at_millis(3_000), CommitVersion(20));
	output_watermarks.publish(OUTPUT, at_millis(1_000), CommitVersion(30));

	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(31)), PublishedWatermark::Visible(at_millis(3_000)));
}

#[test]
fn a_live_publish_supersedes_an_unclamped_hydrated_value_rather_than_maxing_against_it() {
	// A live publish is justified and the hydrated value is not, so max-wins here would keep an unjustified
	// output watermark forever.
	let output_watermarks = OutputWatermarks::default();

	output_watermarks.hydrate(vec![entry(9_000, 10)]);
	output_watermarks.publish(OUTPUT, at_millis(3_000), CommitVersion(20));

	assert_eq!(
		output_watermarks.resolve(OUTPUT, CommitVersion(21)),
		PublishedWatermark::Visible(at_millis(3_000)),
		"the untrusted hydrated value must not survive a live publish"
	);
}

#[test]
fn a_hydrated_output_watermark_stays_withheld_until_the_reader_passes_its_stamp() {
	// A hydrated stamp must stay withheld until the flow replays past it, or the restart seals early.
	let output_watermarks = OutputWatermarks::default();

	output_watermarks.hydrate(vec![entry(5_000, 500)]);
	output_watermarks.publish(OUTPUT, at_millis(5_000), CommitVersion(500));

	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(499)), PublishedWatermark::Withheld);
	assert_eq!(output_watermarks.resolve(OUTPUT, CommitVersion(500)), PublishedWatermark::Withheld);
	assert_eq!(
		output_watermarks.resolve(OUTPUT, CommitVersion(501)),
		PublishedWatermark::Visible(at_millis(5_000))
	);
}

#[test]
fn a_published_watermark_round_trips_through_the_value_encoding() {
	// A lossy encoding resumes a restarted flow at a different watermark or stamp than it saved.
	let (_, published) = entry(1_700_000_000_123, u64::MAX);

	assert_eq!(Published::decode(&published.encode()).unwrap(), published);
}

#[test]
fn a_value_of_the_wrong_width_is_rejected_rather_than_misread() {
	// Reading 8 or 24 bytes as 16 invents a watermark nobody published.
	assert_eq!(Published::decode(&[0u8; 8]).unwrap_err().0.code, "TXN_028");
	assert_eq!(Published::decode(&[0u8; 24]).unwrap_err().0.code, "TXN_028");
}

#[test]
fn the_stamp_orders_lexicographically_the_same_as_numerically() {
	// The saved bytes must keep the on-disk layout, watermark then stamp, both big-endian.
	let (_, low) = entry(0, 2);
	let (_, high) = entry(0, 256);

	assert!(low.encode() < high.encode());
}
