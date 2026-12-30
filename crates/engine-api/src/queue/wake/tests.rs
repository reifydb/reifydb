// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::duration::Duration;

use super::*;

fn zero() -> Duration {
	Duration::from_milliseconds(0).unwrap()
}

fn park(registry: &QueueWakeRegistry, queue: QueueId) -> Arc<WaiterHandle> {
	let waiter = Arc::new(WaiterHandle::new());
	registry.register(queue, waiter.clone());
	waiter
}

#[test]
fn test_a_nudge_wakes_the_oldest_parked_worker_first() {
	let registry = QueueWakeRegistry::new();
	let queue = QueueId(7);

	let first = park(&registry, queue);
	let second = park(&registry, queue);
	let third = park(&registry, queue);

	registry.nudge(queue, 1);

	assert!(first.wait_timeout(zero()), "the oldest parked worker must be the one woken");
	assert!(!second.wait_timeout(zero()), "a single item must not wake a second worker");
	assert!(!third.wait_timeout(zero()));
	assert_eq!(registry.parked(queue), 2, "the woken waiter must leave the park list");
}

#[test]
fn test_a_nudge_that_arrives_before_the_wait_is_not_lost() {
	let registry = QueueWakeRegistry::new();
	let queue = QueueId(1);

	let waiter = park(&registry, queue);
	registry.nudge(queue, 1);

	assert!(waiter.wait_timeout(zero()), "a nudge delivered before the wait must still release it");
}

#[test]
fn test_deregistering_one_waiter_leaves_the_others_parked() {
	let registry = QueueWakeRegistry::new();
	let queue = QueueId(3);

	let first = park(&registry, queue);
	let second = park(&registry, queue);

	registry.deregister(queue, &second);
	assert_eq!(registry.parked(queue), 1);

	registry.nudge(queue, 1);

	assert!(first.wait_timeout(zero()), "the surviving waiter must still be reachable");
	assert!(!second.wait_timeout(zero()), "a deregistered waiter must never be notified");
	assert_eq!(registry.parked(queue), 0);
}

#[test]
fn test_nudging_more_items_than_parked_workers_is_harmless() {
	let registry = QueueWakeRegistry::new();
	let queue = QueueId(9);

	let first = park(&registry, queue);
	let second = park(&registry, queue);

	registry.nudge(queue, 5);

	assert!(first.wait_timeout(zero()));
	assert!(second.wait_timeout(zero()));
	assert_eq!(registry.parked(queue), 0);
}

#[test]
fn test_queues_do_not_share_a_park_list() {
	let registry = QueueWakeRegistry::new();

	let mine = park(&registry, QueueId(1));
	let theirs = park(&registry, QueueId(2));

	registry.nudge(QueueId(1), 4);

	assert!(mine.wait_timeout(zero()));
	assert!(!theirs.wait_timeout(zero()), "a nudge must not cross queue boundaries");
	assert_eq!(registry.parked(QueueId(2)), 1);
}

#[test]
fn test_wake_all_wakes_every_waiter_of_the_queue() {
	let registry = QueueWakeRegistry::new();
	let queue = QueueId(4);

	let first = park(&registry, queue);
	let second = park(&registry, queue);
	let third = park(&registry, queue);

	registry.wake_all(queue);

	assert!(first.wait_timeout(zero()));
	assert!(second.wait_timeout(zero()), "wake_all must not stop at the oldest waiter");
	assert!(third.wait_timeout(zero()));
	assert_eq!(registry.parked(queue), 0, "woken waiters must leave the park list");
}

#[test]
fn test_wake_all_wakes_no_waiter_of_another_queue() {
	let registry = QueueWakeRegistry::new();

	let mine = park(&registry, QueueId(1));
	let theirs = park(&registry, QueueId(2));

	registry.wake_all(QueueId(1));

	assert!(mine.wait_timeout(zero()));
	assert!(!theirs.wait_timeout(zero()), "wake_all must not cross queue boundaries");
	assert_eq!(registry.parked(QueueId(2)), 1);
}

#[test]
fn test_wake_all_on_a_queue_with_no_waiter_is_harmless() {
	let registry = QueueWakeRegistry::new();

	registry.wake_all(QueueId(8));

	assert_eq!(registry.parked(QueueId(8)), 0);
}
