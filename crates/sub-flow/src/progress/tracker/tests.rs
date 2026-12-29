// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeSet,
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
		mpsc,
	},
};

use reifydb_core::actors::flow::FlowActorMessage;
use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	interface::catalog::{flow::FlowId, object::ObjectId},
};
use reifydb_runtime::{
	actor::{
		context::Context,
		mailbox::ActorRef,
		system::{ActorConfig, ActorSystem, testing::TestingSystem},
		traits::{Actor, Directive},
	},
	context::clock::{Clock, MockClock},
};
use reifydb_testing::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};

use super::{COMPLETION_HISTORY, FlowPositionTracker, FlowProgress, FlowWaker};

const PRODUCER: FlowId = FlowId(1);

const READER: FlowId = FlowId(2);

const PRICES: ViewId = ViewId(7);

const SOURCE: ObjectId = ObjectId::View(ViewId(3));

const OTHER: ObjectId = ObjectId::View(ViewId(4));

fn cv(version: u64) -> CommitVersion {
	CommitVersion(version)
}

#[test]
fn a_producer_position_is_not_trusted_until_its_commit_is_read() {
	let mut progress = FlowProgress::default();
	progress.record_completion(PRODUCER, cv(12), cv(10));

	assert_eq!(
		progress.complete_through(PRODUCER, cv(11)),
		None,
		"the commit carrying the output for position 10 is not read yet, so nothing may pass"
	);
	assert_eq!(progress.complete_through(PRODUCER, cv(12)), Some(cv(10)));
}

#[test]
fn a_reader_behind_the_newest_commit_still_resolves_an_older_position() {
	let mut progress = FlowProgress::default();
	progress.record_completion(PRODUCER, cv(10), cv(4));
	progress.record_completion(PRODUCER, cv(20), cv(9));
	progress.record_completion(PRODUCER, cv(30), cv(15));

	assert_eq!(
		progress.complete_through(PRODUCER, cv(25)),
		Some(cv(9)),
		"a reader must get the newest position it has fully read, or an active producer stalls it \
		 forever at its cursor"
	);
	assert_eq!(progress.complete_through(PRODUCER, cv(20)), Some(cv(9)), "an exact commit must resolve");
	assert_eq!(
		progress.complete_through(PRODUCER, cv(9)),
		None,
		"below every recorded commit nothing is proven, and claiming a position would skip output"
	);
}

#[test]
fn pruning_keeps_the_entry_the_slowest_reader_still_needs() {
	let mut progress = FlowProgress::default();
	progress.link_reader(READER, FxHashMap::from_iter([(PRODUCER, FxHashSet::default())]));
	progress.advance_position(READER, cv(25));
	for version in 1..=5u64 {
		progress.advance_last_commit(PRODUCER, cv(version * 10));
		progress.record_landed(PRODUCER, cv(version * 10));
	}

	assert_eq!(
		progress.complete_through(PRODUCER, cv(25)),
		Some(cv(20)),
		"the entry answering the slowest reader must survive, or pruning recreates the stall it \
		 exists to prevent"
	);
	let oldest = progress.completions.get(&PRODUCER).and_then(|h| h.front()).map(|e| e.commit.0);
	assert_eq!(oldest, Some(20), "everything strictly below that entry can never be asked for again");
}

#[test]
fn a_reader_that_never_advances_holds_the_whole_history() {
	let mut progress = FlowProgress::default();
	progress.link_reader(READER, FxHashMap::from_iter([(PRODUCER, FxHashSet::default())]));
	progress.advance_position(READER, cv(0));
	for version in 1..=40u64 {
		progress.advance_last_commit(PRODUCER, cv(version * 10));
		progress.record_landed(PRODUCER, cv(version * 10));
	}

	assert_eq!(
		progress.completions.get(&PRODUCER).map(|h| h.len()),
		Some(40),
		"a stuck reader must keep its answers reachable, or it can never resolve and never recover"
	);
}

#[test]
fn an_unknown_producer_resolves_to_nothing() {
	let progress = FlowProgress::default();
	assert_eq!(
		progress.complete_through(PRODUCER, cv(100)),
		None,
		"a producer that has never committed proves nothing about what it will emit"
	);
}

#[test]
fn completion_history_keeps_the_newest_pairs_within_its_bound() {
	let mut progress = FlowProgress::default();
	for version in 1..=(COMPLETION_HISTORY as u64 + 10) {
		progress.record_completion(PRODUCER, cv(version * 2), cv(version));
	}

	assert_eq!(
		progress.completions.get(&PRODUCER).map(|h| h.len()),
		Some(COMPLETION_HISTORY),
		"an unbounded history would grow with uptime"
	);
	assert_eq!(
		progress.complete_through(PRODUCER, cv(20)),
		None,
		"a reader that falls off the kept window must not be handed a position it cannot prove"
	);
}

#[test]
fn a_repeated_or_regressing_commit_does_not_extend_the_history() {
	let mut progress = FlowProgress::default();
	progress.record_completion(PRODUCER, cv(20), cv(9));
	progress.record_completion(PRODUCER, cv(20), cv(11));
	progress.record_completion(PRODUCER, cv(15), cv(12));

	assert_eq!(
		progress.completions.get(&PRODUCER).map(|h| h.len()),
		Some(1),
		"the lookup scans for the largest commit at or below a bound, so the history must stay sorted"
	);
	assert_eq!(
		progress.complete_through(PRODUCER, cv(20)),
		Some(cv(11)),
		"consuming further without emitting anything new is still progress the reader may use"
	);
	assert_eq!(
		progress.complete_through(PRODUCER, cv(19)),
		None,
		"a commit that went backwards must not lower the bound a reader already resolved"
	);
}

#[test]
fn a_layered_commit_answers_every_source_from_its_first_layer_on() {
	let tracker = FlowPositionTracker::new();
	tracker.update_committed(PRODUCER, cv(10), cv(10), SourceVersion(10));
	tracker.update_committed_layers(PRODUCER, cv(30), cv(31), SourceVersion(21), SourceVersion(30));

	assert_eq!(tracker.commit_through_source(PRODUCER, SourceVersion(20)), Some(cv(10)));
	assert_eq!(tracker.commit_through_source(PRODUCER, SourceVersion(21)), Some(cv(31)));
	assert_eq!(tracker.commit_through_source(PRODUCER, SourceVersion(25)), Some(cv(31)));
	assert_eq!(
		tracker.source_through_commit(PRODUCER, cv(31)),
		Some(SourceVersion(30)),
		"completion still runs through the last layer"
	);
}

#[test]
fn a_checkpoint_carrying_no_output_records_at_the_commit_that_last_landed() {
	let tracker = FlowPositionTracker::new();
	tracker.update_committed(PRODUCER, cv(34), cv(22), SourceVersion(34));
	tracker.update_committed(PRODUCER, cv(38), cv(0), SourceVersion(38));

	assert_eq!(
		tracker.upstream_complete_through(PRODUCER, cv(38)),
		Some(cv(38)),
		"an empty slice commits at version none, and taking that literally drops the advance and \
		 pins every reader at the last version that carried rows"
	);
}

#[test]
fn a_position_published_without_a_commit_still_reaches_readers() {
	let tracker = FlowPositionTracker::new();
	tracker.update_committed(PRODUCER, cv(4), cv(10), SourceVersion(4));
	tracker.update(PRODUCER, cv(7));

	assert_eq!(
		tracker.upstream_complete_through(PRODUCER, cv(10)),
		Some(cv(7)),
		"a producer that consumed further and emitted nothing has nothing left to land, so a reader \
		 at its last commit must not be held back"
	);
}

struct WakeRecorder {
	received: mpsc::Sender<&'static str>,
}

impl Actor for WakeRecorder {
	type State = ();
	type Message = FlowActorMessage;

	fn init(&self, _ctx: &Context<Self::Message>) {}

	fn handle(&self, _state: &mut (), msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		let kind = match msg {
			FlowActorMessage::Wake => "wake",
			FlowActorMessage::Sample => "sample",
			FlowActorMessage::Tick => "tick",
			_ => "other",
		};
		self.received.send(kind).expect("the test still listens for flow messages");
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

fn next_message(system: &ActorSystem, received: &mpsc::Receiver<&'static str>) -> &'static str {
	system.await_message(received, "the recorder must receive the next message")
}

fn send_marker(reader: &ActorRef<FlowActorMessage>, marker: FlowActorMessage) {
	assert!(reader.send(marker).is_ok(), "send marker");
}

#[test]
fn upstream_steps_to_a_reader_with_a_pending_wake_merge_into_one_message() {
	let clock = Clock::testing();
	let actor_system = ActorSystem::testing(clock.clone());
	let (sender, received) = mpsc::channel();
	let reader = actor_system
		.spawner()
		.spawn_flow(
			"wake-recorder",
			WakeRecorder {
				received: sender,
			},
		)
		.actor_ref()
		.clone();
	let pending = Arc::new(AtomicBool::new(false));
	let tracker = FlowPositionTracker::new();
	tracker.set_upstreams(READER, FxHashMap::from_iter([(PRODUCER, FxHashSet::default())]));
	tracker.set_waker(READER, FlowWaker::new(reader.clone(), Arc::clone(&pending), clock));

	tracker.update(PRODUCER, CommitVersion(1));
	tracker.update(PRODUCER, CommitVersion(2));
	tracker.update_committed(PRODUCER, CommitVersion(3), CommitVersion(3), SourceVersion(3));
	send_marker(&reader, FlowActorMessage::Sample);
	assert_eq!(next_message(&actor_system, &received), "wake", "the first upstream step must wake the reader");
	assert_eq!(
		next_message(&actor_system, &received),
		"sample",
		"upstream steps before the reader drains must merge into the first wake"
	);

	pending.store(false, Ordering::SeqCst);
	tracker.update_committed(PRODUCER, CommitVersion(4), CommitVersion(4), SourceVersion(4));
	send_marker(&reader, FlowActorMessage::Tick);
	assert_eq!(
		next_message(&actor_system, &received),
		"wake",
		"a step after the reader cleared its wake must wake it again, or it never sees that step"
	);
	assert_eq!(next_message(&actor_system, &received), "tick", "exactly one wake must follow the cleared flag");
}

fn coalescing_harness() -> (
	TestingSystem,
	Clock,
	FlowPositionTracker,
	ActorRef<FlowActorMessage>,
	Arc<AtomicBool>,
	mpsc::Receiver<&'static str>,
) {
	let clock = Clock::Mock(MockClock::from_millis(0));
	let actor_system = ActorSystem::testing(Clock::testing());
	let (sender, received) = mpsc::channel();
	let reader = actor_system
		.spawner()
		.spawn_flow(
			"wake-recorder",
			WakeRecorder {
				received: sender,
			},
		)
		.actor_ref()
		.clone();
	let pending = Arc::new(AtomicBool::new(false));
	let tracker = FlowPositionTracker::new();
	tracker.set_upstreams(READER, FxHashMap::from_iter([(PRODUCER, FxHashSet::default())]));
	tracker.set_waker(READER, FlowWaker::new(reader.clone(), Arc::clone(&pending), clock.clone()));
	(actor_system, clock, tracker, reader, pending, received)
}

#[test]
fn a_folding_reader_merges_wakes_while_pending_and_is_woken_after_every_drain() {
	let (actor_system, clock, tracker, reader, pending, received) = coalescing_harness();

	tracker.update(PRODUCER, CommitVersion(1));
	assert_eq!(
		next_message(&actor_system, &received),
		"wake",
		"the first upstream step must wake a folding reader"
	);

	tracker.update(PRODUCER, CommitVersion(2));
	send_marker(&reader, FlowActorMessage::Sample);
	assert_eq!(
		next_message(&actor_system, &received),
		"sample",
		"a step while the first wake is still pending must merge into it, or the reader never folds"
	);

	pending.store(false, Ordering::SeqCst);
	tracker.update(PRODUCER, CommitVersion(3));
	send_marker(&reader, FlowActorMessage::Tick);
	assert_eq!(
		next_message(&actor_system, &received),
		"wake",
		"a step inside the window after the reader drained must wake it, or it stalls until an unrelated drain"
	);
	assert_eq!(next_message(&actor_system, &received), "tick", "exactly one wake must follow the drained flag");

	clock.as_mock().expect("the harness drives a mock clock").advance_millis(21);
	pending.store(false, Ordering::SeqCst);
	tracker.update(PRODUCER, CommitVersion(4));
	assert_eq!(
		next_message(&actor_system, &received),
		"wake",
		"a step after the window elapses must wake the reader"
	);
}

#[test]
fn the_full_wake_ignores_the_coalesce_window() {
	let (actor_system, _clock, tracker, reader, pending, received) = coalescing_harness();

	tracker.update(PRODUCER, CommitVersion(1));
	assert_eq!(
		next_message(&actor_system, &received),
		"wake",
		"the first upstream step must wake a folding reader"
	);

	pending.store(false, Ordering::SeqCst);
	tracker.wake_flows_now([READER]);
	send_marker(&reader, FlowActorMessage::Sample);
	assert_eq!(
		next_message(&actor_system, &received),
		"wake",
		"the full wake must reach a reader inside its coalesce window, or liveness rests on nothing"
	);
	assert_eq!(next_message(&actor_system, &received), "sample", "exactly one wake must follow the full wake");
}

#[test]
fn a_flow_has_readers_only_while_another_flow_lists_it_upstream() {
	let tracker = FlowPositionTracker::new();
	assert!(!tracker.has_readers(PRODUCER), "an unlinked flow must have no readers");

	tracker.set_upstreams(READER, FxHashMap::from_iter([(PRODUCER, FxHashSet::default())]));
	assert!(tracker.has_readers(PRODUCER), "a linked producer must have readers");
	assert!(!tracker.has_readers(READER), "the reader itself is read by nobody");

	tracker.set_upstreams(READER, FxHashMap::default());
	assert!(!tracker.has_readers(PRODUCER), "relinking the reader without the producer must clear it");

	tracker.set_upstreams(READER, FxHashMap::from_iter([(PRODUCER, FxHashSet::default())]));
	tracker.remove(READER);
	assert!(!tracker.has_readers(PRODUCER), "removing the last reader must clear it");
}

#[test]
fn a_removed_flow_nobody_reads_leaves_no_history_behind() {
	// Without this every dropped view keeps its history in memory until a restart.
	let tracker = FlowPositionTracker::new();
	tracker.update_committed(PRODUCER, cv(5), cv(10), sv(5));
	assert_eq!(sources(&tracker, PRODUCER), [5], "precondition: the flow must have a history");

	tracker.remove(PRODUCER);
	assert!(sources(&tracker, PRODUCER).is_empty(), "the removed flow still has a history");
}

#[test]
fn a_removed_flow_keeps_its_history_until_its_last_reader_is_gone() {
	// A lookup that still runs panics without this history, so it must never go before its last reader.
	let tracker = FlowPositionTracker::new();
	tracker.set_upstreams(READER, FxHashMap::from_iter([(PRODUCER, FxHashSet::default())]));
	tracker.update_committed(PRODUCER, cv(5), cv(10), sv(5));

	tracker.remove(PRODUCER);
	assert_eq!(sources(&tracker, PRODUCER), [5], "a running reader lost the history it reads");

	tracker.remove(READER);
	assert!(sources(&tracker, PRODUCER).is_empty(), "the last reader is gone, but the history stayed");
}

#[test]
fn a_removed_flow_loses_its_history_when_its_last_reader_switches_away() {
	// A rebuilt unit drops a source without being removed, otherwise that history stays until a restart.
	let tracker = FlowPositionTracker::new();
	tracker.set_upstreams(READER, FxHashMap::from_iter([(PRODUCER, FxHashSet::default())]));
	tracker.update_committed(PRODUCER, cv(5), cv(10), sv(5));
	tracker.remove(PRODUCER);

	tracker.set_upstreams(READER, FxHashMap::default());
	assert!(sources(&tracker, PRODUCER).is_empty(), "nobody reads the removed flow, but its history stayed");
}

use std::collections::BTreeMap;

use reifydb_flow_async::transaction::LookupVersions;
use reifydb_model::interface::catalog::id::object::ViewId;

fn sv(version: u64) -> SourceVersion {
	SourceVersion(version)
}

fn sources(tracker: &FlowPositionTracker, flow: FlowId) -> Vec<u64> {
	tracker.inner.read().completions.get(&flow).map(|h| h.iter().map(|e| e.source.0).collect()).unwrap_or_default()
}

#[test]
fn commit_through_source_answers_by_source_not_by_position() {
	let tracker = FlowPositionTracker::new();
	tracker.update_committed(PRODUCER, cv(5), cv(10), sv(5));
	tracker.update_committed(PRODUCER, cv(8), cv(20), sv(8));
	tracker.update_committed(PRODUCER, cv(15), cv(30), sv(12));

	assert_eq!(tracker.commit_through_source(PRODUCER, sv(5)), Some(cv(10)));
	assert_eq!(tracker.commit_through_source(PRODUCER, sv(9)), Some(cv(20)));
	assert_eq!(
		tracker.commit_through_source(PRODUCER, sv(14)),
		Some(cv(30)),
		"source 12 landed at C30, so a lookup at source 14 must read C30"
	);
	assert_eq!(
		tracker.commit_through_source(PRODUCER, sv(4)),
		None,
		"no commit covers source 4, so the lookup must not be handed a version"
	);
}

#[test]
fn commit_through_commit_answers_the_last_commit_at_or_below_a_version() {
	let tracker = FlowPositionTracker::new();
	tracker.update_committed(PRODUCER, cv(5), cv(10), sv(5));
	tracker.update_committed(PRODUCER, cv(8), cv(20), sv(8));

	assert_eq!(tracker.commit_through_commit(PRODUCER, cv(19)), Some(cv(10)));
	assert_eq!(tracker.commit_through_commit(PRODUCER, cv(20)), Some(cv(20)));
	assert_eq!(tracker.commit_through_commit(PRODUCER, cv(9)), None, "no commit at or below 9");
}

#[test]
fn a_tick_between_two_sourced_commits_never_lowers_a_completion_source() {
	let tracker = FlowPositionTracker::new();
	tracker.update_committed(PRODUCER, cv(10), cv(20), sv(10));
	tracker.record_commit(PRODUCER, cv(25));
	tracker.update(PRODUCER, cv(12));
	tracker.update_committed(PRODUCER, cv(15), cv(30), sv(15));

	let recorded = sources(&tracker, PRODUCER);
	assert_eq!(recorded, vec![10, 10, 15], "each landing must keep or raise the source");
	assert!(recorded.is_sorted(), "sources must never decrease across a tick");
	assert_eq!(
		tracker.commit_through_source(PRODUCER, sv(12)),
		Some(cv(25)),
		"the tick commit holds everything through source 10 plus the tick's own output"
	);
	assert_eq!(tracker.commit_through_source(PRODUCER, sv(15)), Some(cv(30)));
	assert_eq!(tracker.commit_through_source(PRODUCER, sv(9)), None);
}

#[test]
fn a_lower_source_after_a_higher_one_is_clamped_not_recorded() {
	let tracker = FlowPositionTracker::new();
	tracker.update_committed(PRODUCER, cv(10), cv(20), sv(10));
	tracker.update_committed(PRODUCER, cv(11), cv(30), sv(7));

	assert_eq!(sources(&tracker, PRODUCER), vec![10, 10]);
	assert_eq!(tracker.commit_through_source(PRODUCER, sv(10)), Some(cv(30)));
}

#[test]
fn an_equal_commit_keeps_its_first_source() {
	let tracker = FlowPositionTracker::new();
	tracker.update_committed(PRODUCER, cv(10), cv(20), sv(10));
	tracker.update_committed(PRODUCER, cv(14), cv(0), sv(14));

	assert_eq!(sources(&tracker, PRODUCER), vec![10]);
	assert_eq!(tracker.commit_through_source(PRODUCER, sv(12)), Some(cv(20)));
	assert_eq!(tracker.commit_through_source(PRODUCER, sv(14)), Some(cv(20)));
}

#[test]
fn lookup_versions_resolve_the_view_through_its_producer() {
	let tracker = FlowPositionTracker::new();
	tracker.update_committed(PRODUCER, cv(8), cv(20), sv(8));
	tracker.set_lookup_producers(READER, BTreeMap::from([(PRICES, PRODUCER)]));
	let versions = tracker.lookup_versions(READER);

	assert_eq!(versions.view_version(PRICES, sv(9)), Some(cv(20)));
	assert_eq!(versions.view_version(ViewId(8), sv(9)), None, "an unmapped view has no producer");
	assert_eq!(tracker.lookup_versions(PRODUCER).view_version(PRICES, sv(9)), None, "the map is per reading flow");

	tracker.remove(READER);
	assert_eq!(versions.view_version(PRICES, sv(9)), None, "a removed reader keeps no producer map");
}

#[test]
fn pruning_for_a_lookup_reader_keeps_the_entry_its_next_source_needs() {
	let tracker = FlowPositionTracker::new();
	tracker.set_upstreams(READER, FxHashMap::from_iter([(PRODUCER, FxHashSet::default())]));
	tracker.update(READER, cv(25));
	for step in 1..=5u64 {
		tracker.update_committed(PRODUCER, cv(step * 10), cv(step * 10), sv(step * 10));
	}

	assert_eq!(tracker.commit_through_source(PRODUCER, sv(26)), Some(cv(20)));
	assert_eq!(tracker.commit_through_source(PRODUCER, sv(50)), Some(cv(50)));
}

#[test]
fn the_newest_tick_output_of_a_flow_is_kept_until_the_flow_is_removed() {
	// An older source replacing a newer one lets a reader join before it read the newer tick commit.
	let tracker = FlowPositionTracker::new();
	assert_eq!(tracker.last_tick_output(PRODUCER), None);

	tracker.record_tick_output(PRODUCER, SourceVersion(37));
	tracker.record_tick_output(PRODUCER, SourceVersion(35));
	assert_eq!(tracker.last_tick_output(PRODUCER), Some(SourceVersion(37)));

	tracker.remove(PRODUCER);
	assert_eq!(tracker.last_tick_output(PRODUCER), None);
}

fn reader_of_source_at(position: u64) -> FlowPositionTracker {
	let tracker = FlowPositionTracker::new();
	tracker.set_source_objects(READER, Arc::new(BTreeSet::from([SOURCE])));
	tracker.update(READER, cv(position));
	tracker
}

#[test]
fn a_flow_behind_a_change_of_its_own_source_is_unread() {
	// A change the flow never reads is exactly what a missed wake leaves behind.
	let tracker = reader_of_source_at(10);
	assert_eq!(tracker.unread_flows(&BTreeMap::from([(SOURCE, cv(11))])), vec![READER]);
	assert_eq!(tracker.unread_flows(&BTreeMap::from([(SOURCE, cv(10))])), Vec::<FlowId>::new());
}

#[test]
fn a_flow_behind_a_change_it_does_not_read_is_not_unread() {
	// An idle flow must never count, otherwise every write to an unrelated table fails the wait.
	let tracker = reader_of_source_at(10);
	assert_eq!(tracker.unread_flows(&BTreeMap::from([(OTHER, cv(99))])), Vec::<FlowId>::new());
}

#[test]
fn a_flow_that_did_not_pass_its_own_commit_is_unread() {
	// Without its own commit counted, a flow stuck behind its own write looks idle.
	let tracker = reader_of_source_at(10);
	tracker.record_commit(READER, cv(12));
	assert_eq!(tracker.unread_flows(&BTreeMap::new()), vec![READER]);
	tracker.update(READER, cv(12));
	assert_eq!(tracker.unread_flows(&BTreeMap::new()), Vec::<FlowId>::new());
}

#[test]
fn a_retrying_flow_is_not_unread_until_its_position_moves_again() {
	// A retry waits for its timer on purpose, but a mark that never clears would hide every later miss.
	let tracker = reader_of_source_at(10);
	tracker.mark_retrying(READER);
	assert_eq!(tracker.unread_flows(&BTreeMap::from([(SOURCE, cv(11))])), Vec::<FlowId>::new());
	tracker.update(READER, cv(11));
	assert_eq!(tracker.unread_flows(&BTreeMap::from([(SOURCE, cv(12))])), vec![READER]);
}
