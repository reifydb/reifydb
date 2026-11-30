// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{sync::Arc, thread};

use reifydb_value::byte_size::ByteSize;

use super::MemoryBudget;

#[test]
fn charge_and_release_track_used() {
	let budget = MemoryBudget::new(ByteSize::from_kib(4));
	budget.charge(ByteSize::from_kib(1));
	budget.charge(ByteSize::from_kib(2));
	assert_eq!(budget.used(), ByteSize::from_kib(3));
	budget.release(ByteSize::from_kib(2));
	assert_eq!(budget.used(), ByteSize::from_kib(1));
}

#[test]
fn over_budget_trips_only_above_limit() {
	let budget = MemoryBudget::new(ByteSize::from_kib(2));
	budget.charge(ByteSize::from_kib(2));
	assert!(!budget.over_budget(), "used == limit is within budget");
	budget.charge(ByteSize::from_bytes(1));
	assert!(budget.over_budget(), "one byte over the limit trips it");
}

#[test]
fn release_saturates_at_zero() {
	let budget = MemoryBudget::new(ByteSize::from_kib(4));
	budget.charge(ByteSize::from_kib(1));
	budget.release(ByteSize::from_kib(5));
	assert_eq!(budget.used(), ByteSize::ZERO, "release never underflows the counter");
}

#[test]
fn try_charge_commits_only_when_it_fits() {
	let budget = MemoryBudget::new(ByteSize::from_kib(4));
	assert!(budget.try_charge(ByteSize::from_kib(3)), "charge within limit succeeds");
	assert_eq!(budget.used(), ByteSize::from_kib(3));
	assert!(budget.try_charge(ByteSize::from_kib(1)), "charge up to exactly the limit succeeds");
	assert_eq!(budget.used(), ByteSize::from_kib(4));
}

#[test]
fn try_charge_rejects_and_leaves_used_unchanged() {
	let budget = MemoryBudget::new(ByteSize::from_kib(4));
	budget.charge(ByteSize::from_kib(3));
	assert!(!budget.try_charge(ByteSize::from_kib(2)), "a charge that would exceed the limit is rejected");
	assert_eq!(budget.used(), ByteSize::from_kib(3), "a rejected charge must not mutate used");
}

#[test]
fn reset_zeroes_used_and_keeps_limit() {
	let budget = MemoryBudget::new(ByteSize::from_kib(4));
	budget.charge(ByteSize::from_kib(3));
	budget.reset();
	assert_eq!(budget.used(), ByteSize::ZERO);
	assert_eq!(budget.limit(), ByteSize::from_kib(4));
}

#[test]
fn concurrent_try_charge_never_exceeds_limit() {
	let budget = Arc::new(MemoryBudget::new(ByteSize::from_bytes(10_000)));
	let threads = 16;
	let attempts_per_thread = 2_000;
	let charge_amount = 7u64;

	let handles: Vec<_> = (0..threads)
		.map(|_| {
			let budget = budget.clone();
			thread::spawn(move || {
				(0..attempts_per_thread)
					.filter(|_| budget.try_charge(ByteSize::from_bytes(charge_amount)))
					.count()
			})
		})
		.collect();

	let total_successes: u64 = handles.into_iter().map(|h| h.join().unwrap() as u64).sum();

	assert!(
		budget.used().as_bytes() <= budget.limit().as_bytes(),
		"the CAS retry loop must never let concurrent charges overshoot the limit"
	);
	assert_eq!(
		budget.used().as_bytes(),
		total_successes * charge_amount,
		"used must equal exactly the sum of successful charges, with no lost or duplicated updates"
	);
}
