// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	panic::{AssertUnwindSafe, catch_unwind},
	sync::Arc,
};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_transaction_api::staged::{StagedBatch, StagedCommit};
use reifydb_value::value::{
	Value,
	change_op::ChangeOp,
	value_type::{ValueType, field::FieldType},
};

use super::{commits::Commits, store_capacity::StoreCapacity, *};

fn test_columns(value: u8) -> (Arc<RowLayout>, Vec<Row>) {
	let layout = RowLayout::overlay([("test".to_string(), FieldType::from(ValueType::Uint8))]).unwrap();
	(Arc::new(layout), vec![Row::new(Default::default(), [Value::Uint8(value)].into_iter().collect())])
}

fn stage(id: EphemeralSubscriptionId, values: &[u8]) -> HashMap<EphemeralSubscriptionId, Vec<StagedCommit>> {
	let mut map = HashMap::new();
	map.insert(
		id,
		values.iter()
			.copied()
			.map(|v| {
				let (layout, rows) = test_columns(v);
				vec![StagedBatch {
					op: ChangeOp::Insert,
					layout,
					rows,
					numbers: None,
					lease: None,
				}]
			})
			.collect(),
	);
	map
}

#[test]
fn test_register_and_commit() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id = store.next_id();
	store.register(id);

	store.commit_staged(stage(id, &[1]));

	let drained = store.drain(&id, Commits::new(10));
	assert_eq!(drained.len(), 1);
}

#[test]
fn test_commit_to_unregistered_is_dropped() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id = EphemeralSubscriptionId(999);

	store.commit_staged(stage(id, &[1]));

	let drained = store.drain(&id, Commits::new(10));
	assert!(drained.is_empty());
}

#[test]
fn commit_staged_past_capacity_marks_the_ephemeral_subscription_lagged() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(2));
	let id = store.next_id();
	store.register(id);

	store.commit_staged(stage(id, &[1]));
	store.commit_staged(stage(id, &[2]));
	assert_eq!(store.overrun(&id), None, "a buffer exactly at capacity has not lost anything yet");

	store.commit_staged(stage(id, &[3]));

	assert_eq!(
		store.overrun(&id),
		Some(3),
		"overflowing must terminate the subscription and record how far past capacity it went"
	);
}

#[test]
fn a_lagged_ephemeral_subscription_drops_its_queued_batches() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(2));
	let id = store.next_id();
	store.register(id);

	store.commit_staged(stage(id, &[1]));
	store.commit_staged(stage(id, &[2]));
	store.commit_staged(stage(id, &[3]));

	assert!(
		store.drain(&id, Commits::new(10)).is_empty(),
		"a lagged subscription must surrender its queue, not a prefix of it"
	);
}

#[test]
fn a_lagged_ephemeral_subscription_accepts_no_further_batches() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(2));
	let id = store.next_id();
	store.register(id);

	store.commit_staged(stage(id, &[1]));
	store.commit_staged(stage(id, &[2]));
	store.commit_staged(stage(id, &[3]));
	store.commit_staged(stage(id, &[4]));

	assert!(store.overrun(&id).is_some(), "the overrun must never clear back to none");
	assert!(
		store.drain(&id, Commits::new(10)).is_empty(),
		"no batch may be queued after the subscription is lagged"
	);
}

#[test]
fn an_ephemeral_subscription_under_capacity_is_never_lagged() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id = store.next_id();
	store.register(id);

	store.commit_staged(stage(id, &[1, 2, 3]));

	assert_eq!(store.overrun(&id), None);
	assert_eq!(store.drain(&id, Commits::new(10)).len(), 3);
}

#[test]
fn overrun_counts_every_batch_the_lag_discarded() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(2));
	let id = store.next_id();
	store.register(id);

	store.commit_staged(stage(id, &[1]));
	store.commit_staged(stage(id, &[2]));
	assert_eq!(store.overrun(&id), None, "a buffer at capacity has not discarded anything yet");

	store.commit_staged(stage(id, &[3, 4, 5]));

	assert_eq!(store.overrun(&id), Some(5), "two queued batches plus three refused must all be counted");
}

#[test]
fn overrun_keeps_accumulating_while_the_ephemeral_subscription_stays_lagged() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(2));
	let id = store.next_id();
	store.register(id);

	store.commit_staged(stage(id, &[1]));
	store.commit_staged(stage(id, &[2]));
	store.commit_staged(stage(id, &[3]));
	assert_eq!(store.overrun(&id), Some(3));

	store.commit_staged(stage(id, &[4, 5]));

	assert_eq!(store.overrun(&id), Some(5), "batches refused after the lag must be counted too");
}

#[test]
fn test_drain_partial_then_full() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id = store.next_id();
	store.register(id);

	store.commit_staged(stage(id, &[1, 2, 3]));

	let drained = store.drain(&id, Commits::new(2));
	assert_eq!(drained.len(), 2);

	let remaining = store.drain(&id, Commits::new(10));
	assert_eq!(remaining.len(), 1);

	let empty = store.drain(&id, Commits::new(10));
	assert!(empty.is_empty());
}

#[test]
fn test_unregister_removes_from_active() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id = store.next_id();
	store.register(id);

	assert!(store.active_ephemeral_subscriptions().contains(&id));
	assert!(store.unregister(&id));
	assert!(!store.active_ephemeral_subscriptions().contains(&id));
	assert!(!store.unregister(&id));
}

#[test]
fn test_active_ephemeral_subscriptions() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id1 = store.next_id();
	let id2 = store.next_id();
	store.register(id1);
	store.register(id2);

	let active = store.active_ephemeral_subscriptions();
	assert_eq!(active.len(), 2);
	assert!(active.contains(&id1));
	assert!(active.contains(&id2));
}

#[test]
fn pending_commits_is_zero_until_something_is_committed() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	assert_eq!(store.pending_commits(), 0, "a fresh store buffers nothing");

	let id = store.next_id();
	store.register(id);

	assert_eq!(store.pending_commits(), 0, "registering a subscription queues no work by itself");
}

#[test]
fn pending_commits_sums_every_ephemeral_subscription() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let first = store.next_id();
	let second = store.next_id();
	store.register(first);
	store.register(second);

	store.commit_staged(stage(first, &[1, 2]));
	assert_eq!(store.pending_commits(), 2);

	store.commit_staged(stage(second, &[3, 4, 5]));
	assert_eq!(store.pending_commits(), 5, "both queues must be counted");
}

#[test]
fn pending_commits_tracks_what_a_drain_leaves_behind() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id = store.next_id();
	store.register(id);

	store.commit_staged(stage(id, &[1, 2, 3]));
	assert_eq!(store.pending_commits(), 3);

	assert_eq!(store.drain(&id, Commits::new(2)).len(), 2);
	assert_eq!(store.pending_commits(), 1, "only the undrained remainder is still pending");

	assert_eq!(store.drain(&id, Commits::new(10)).len(), 1);
	assert_eq!(store.pending_commits(), 0, "a fully drained store is quiescent again");
}

#[test]
fn a_lagged_ephemeral_subscription_has_no_pending_commits() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(2));
	let id = store.next_id();
	store.register(id);

	store.commit_staged(stage(id, &[1]));
	store.commit_staged(stage(id, &[2]));
	store.commit_staged(stage(id, &[3]));
	assert!(store.overrun(&id).is_some(), "the subscription is lagged");

	assert_eq!(store.pending_commits(), 0, "a lagged subscription surrendered its queue and takes no more");
}

#[test]
fn test_unique_ids() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id1 = store.next_id();
	let id2 = store.next_id();
	let id3 = store.next_id();
	assert_ne!(id1, id2);
	assert_ne!(id2, id3);
}

#[test]
fn the_hydration_guard_marks_the_ephemeral_subscription_for_exactly_its_scope() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id = store.next_id();
	store.register(id);

	assert!(!store.is_hydrating(&id), "a fresh subscription is not hydrating");
	{
		let _hydration = HydrationGuard::new(&store, id);
		assert!(store.is_hydrating(&id), "the guard must mark the subscription while it lives");
	}
	assert!(!store.is_hydrating(&id), "leaving the scope must clear the flag");
}

#[test]
fn the_hydration_guard_clears_the_flag_when_the_scope_returns_early() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id = store.next_id();
	store.register(id);

	let outcome: Option<()> = {
		let _hydration = HydrationGuard::new(&store, id);
		assert!(store.is_hydrating(&id), "the guard marks the subscription before the failure");
		None
	};

	assert!(outcome.is_none(), "the body must have taken the early-return path");
	assert!(!store.is_hydrating(&id), "an early return must still clear the hydrating flag");
}

#[test]
fn the_hydration_guard_clears_the_flag_when_the_scope_panics() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id = store.next_id();
	store.register(id);

	let panicked = catch_unwind(AssertUnwindSafe(|| {
		let _hydration = HydrationGuard::new(&store, id);
		panic!("hydration failed");
	}));

	assert!(panicked.is_err(), "the body must have panicked");
	assert!(!store.is_hydrating(&id), "a panic must still clear the hydrating flag");
}

#[test]
fn test_ephemeral_subscription_stats() {
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(2));
	let pending = store.next_id();
	let lagged = store.next_id();
	store.register(pending);
	store.register(lagged);

	store.commit_staged(stage(pending, &[1]));
	store.begin_hydration(pending);
	store.commit_staged(stage(lagged, &[1, 2, 3]));

	let mut stats = store.ephemeral_subscription_stats();
	stats.sort_by_key(|row| row.id);

	assert_eq!(
		stats,
		vec![
			EphemeralSubscriptionStats {
				id: pending,
				capacity: 2,
				pending: 1,
				overrun: None,
				hydrating: true,
			},
			EphemeralSubscriptionStats {
				id: lagged,
				capacity: 2,
				pending: 0,
				overrun: Some(3),
				hydrating: false,
			},
		]
	);
}

#[test]
fn a_failed_ephemeral_subscription_drops_its_queue_and_takes_no_more_batches() {
	// A row kept after the failure would reach the subscriber as if none were missing.
	let store = EphemeralSubscriptionStore::new(StoreCapacity::new(16));
	let id = store.next_id();
	let other = store.next_id();
	store.register(id);
	store.register(other);
	store.commit_staged(stage(id, &[1]));

	let diagnostic = Diagnostic {
		code: "FIRST".to_string(),
		..Default::default()
	};
	store.fail(&id, diagnostic);
	store.commit_staged(stage(id, &[2]));
	store.commit_staged(stage(other, &[3]));

	assert!(store.drain(&id, Commits::new(10)).is_empty(), "nothing may be delivered after a failure");
	assert_eq!(store.failure(&id).map(|failure| failure.code).as_deref(), Some("FIRST"));
	assert!(store.failure(&other).is_none(), "a failure belongs to one subscription");
	assert_eq!(store.drain(&other, Commits::new(10)).len(), 1, "the other subscription keeps its rows");
}
