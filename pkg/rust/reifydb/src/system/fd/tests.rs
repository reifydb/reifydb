// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use libc::{RLIMIT_NOFILE, getrlimit, rlimit, setrlimit};

use super::*;

#[test]
fn raises_soft_limit_to_hard_and_is_idempotent() {
	// SAFETY: single getrlimit/setrlimit calls on a fully initialized struct.
	unsafe {
		let mut original = rlimit {
			rlim_cur: 0,
			rlim_max: 0,
		};
		assert_eq!(getrlimit(RLIMIT_NOFILE, &mut original), 0);

		// Deliberately lower the soft limit so the raise has an observable effect.
		let lowered = rlimit {
			rlim_cur: 64,
			rlim_max: original.rlim_max,
		};
		assert_eq!(setrlimit(RLIMIT_NOFILE, &lowered), 0);

		raise_fd_limit();

		let mut after = rlimit {
			rlim_cur: 0,
			rlim_max: 0,
		};
		assert_eq!(getrlimit(RLIMIT_NOFILE, &mut after), 0);
		assert_eq!(after.rlim_cur, after.rlim_max, "soft limit should be raised to hard limit");

		// Calling again must not lower the limit or panic.
		raise_fd_limit();
		let mut again = rlimit {
			rlim_cur: 0,
			rlim_max: 0,
		};
		assert_eq!(getrlimit(RLIMIT_NOFILE, &mut again), 0);
		assert_eq!(again.rlim_cur, after.rlim_cur);
	}
}
