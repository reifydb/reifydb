// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn try_acquire_succeeds_when_above_cutoff() {
	let leases = VersionLeases::new();
	let guard = leases.try_acquire(CommitVersion(10), CommitVersion(5)).expect("acquire");
	assert_eq!(guard.version(), CommitVersion(10));
	assert_eq!(leases.active_min(), Some(CommitVersion(10)));
}

#[test]
fn try_acquire_succeeds_at_qdu() {
	let leases = VersionLeases::new();
	let guard = leases.try_acquire(CommitVersion(7), CommitVersion(7)).expect("acquire");
	assert_eq!(guard.version(), CommitVersion(7));
}

#[test]
fn try_acquire_fails_below_cutoff() {
	let leases = VersionLeases::new();
	let err = leases.try_acquire(CommitVersion(3), CommitVersion(10)).unwrap_err();
	assert!(format!("{:?}", err).contains("TXN_012") || err.0.code == "TXN_012");
}

#[test]
fn try_acquire_fails_below_existing_min_active() {
	let leases = VersionLeases::new();
	let _g = leases.try_acquire(CommitVersion(20), CommitVersion(5)).expect("acquire");
	let err = leases.try_acquire(CommitVersion(10), CommitVersion(25)).unwrap_err();
	assert_eq!(err.0.code, "TXN_012");
}

#[test]
fn drop_releases_lease() {
	let leases = VersionLeases::new();
	{
		let _g = leases.try_acquire(CommitVersion(5), CommitVersion(0)).expect("acquire");
		assert_eq!(leases.active_min(), Some(CommitVersion(5)));
	}
	assert_eq!(leases.active_min(), None);
}

#[test]
fn refcount_keeps_lease_alive_until_last_drop() {
	let leases = VersionLeases::new();
	let g1 = leases.try_acquire(CommitVersion(5), CommitVersion(0)).expect("acquire");
	let g2 = leases.try_acquire(CommitVersion(5), CommitVersion(0)).expect("acquire");
	drop(g1);
	assert_eq!(leases.active_min(), Some(CommitVersion(5)));
	drop(g2);
	assert_eq!(leases.active_min(), None);
}

#[test]
fn clone_keeps_lease_alive_until_last_clone_drops() {
	let leases = VersionLeases::new();
	let g = leases.try_acquire(CommitVersion(5), CommitVersion(0)).expect("acquire");
	let g_clone = g.clone();
	drop(g);
	assert_eq!(leases.active_min(), Some(CommitVersion(5)));
	drop(g_clone);
	assert_eq!(leases.active_min(), None);
}

#[test]
fn active_min_tracks_smallest_version() {
	let leases = VersionLeases::new();
	let _a = leases.try_acquire(CommitVersion(20), CommitVersion(0)).expect("acquire");
	let _b = leases.try_acquire(CommitVersion(15), CommitVersion(0)).expect("acquire");
	let _c = leases.try_acquire(CommitVersion(30), CommitVersion(0)).expect("acquire");
	assert_eq!(leases.active_min(), Some(CommitVersion(15)));
}
