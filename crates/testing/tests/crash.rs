// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use std::{env, ffi::OsStr, fs, path::Path, process};

use reifydb_testing::{
	crash::{LifeEnd, run_life, wait_for_kill},
	tempdir::temp_dir,
};

const LIFE: &str = "REIFYDB_TEST_CRASH_LIFE";

fn is_first_life() -> Option<String> {
	env::var(LIFE).ok()
}

#[test]
fn a_life_that_waits_is_killed() {
	// A waiting life taken for finished would make the caller skip every crash.
	if let Some(path) = is_first_life() {
		fs::write(Path::new(&path).join("before"), "").expect("write before the wait");
		wait_for_kill();
	}
	temp_dir(|dir| {
		let end = run_life("a_life_that_waits_is_killed", &[(LIFE, dir.as_os_str())]);
		assert_eq!(end, LifeEnd::Killed);
		assert!(dir.join("before").exists(), "the first life must have reached the wait");
		Ok(())
	})
	.expect("a temp folder");
}

#[test]
fn a_life_that_ends_by_itself_is_finished_not_killed() {
	// A caller skips a finished life, so counting it as killed would check a crash that never happened.
	if is_first_life().is_some() {
		process::exit(0);
	}
	let end = run_life("a_life_that_ends_by_itself_is_finished_not_killed", &[(LIFE, OsStr::new("1"))]);
	assert_eq!(end, LifeEnd::Finished);
}

#[test]
#[should_panic(expected = "the first life must end by the kill or cleanly")]
fn a_life_that_fails_fails_the_caller() {
	// A failed life taken for a crash would hide the real error of the first life.
	if is_first_life().is_some() {
		process::exit(3);
	}
	run_life("a_life_that_fails_fails_the_caller", &[(LIFE, OsStr::new("1"))]);
}

#[test]
#[should_panic(expected = "the first life ran no test")]
fn a_wrong_test_name_fails_the_caller() {
	// A wrong name runs nothing and exits cleanly, so every schedule would be skipped in silence.
	run_life("no_test_has_this_name", &[(LIFE, OsStr::new("1"))]);
}
