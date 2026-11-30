// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

/// The default soft `RLIMIT_NOFILE` (often 1024) is exhausted by concurrent connections and
/// surfaces as `accept error: Too many open files (os error 24)`; the hard limit is reachable
/// without root. Idempotent, and never panics: on failure it warns and leaves the limit unchanged.
#[cfg(unix)]
pub fn raise_fd_limit() {
	use std::io::Error;

	use libc::{RLIMIT_NOFILE, getrlimit, rlimit, setrlimit};
	use tracing::{info, warn};

	// SAFETY: `getrlimit`/`setrlimit` read/write only the provided `rlimit`
	// struct for a valid resource id. The struct is fully initialized before
	// it is read.
	unsafe {
		let mut limit = rlimit {
			rlim_cur: 0,
			rlim_max: 0,
		};
		if getrlimit(RLIMIT_NOFILE, &mut limit) != 0 {
			warn!("failed to read RLIMIT_NOFILE: {}", Error::last_os_error());
			return;
		}

		if limit.rlim_cur >= limit.rlim_max {
			info!("RLIMIT_NOFILE soft limit already at hard limit ({})", limit.rlim_max);
			return;
		}

		let previous = limit.rlim_cur;
		limit.rlim_cur = limit.rlim_max;
		if setrlimit(RLIMIT_NOFILE, &limit) != 0 {
			warn!(
				"failed to raise RLIMIT_NOFILE from {} to {}: {}",
				previous,
				limit.rlim_max,
				Error::last_os_error()
			);
			return;
		}

		info!("raised RLIMIT_NOFILE soft limit from {} to {}", previous, limit.rlim_max);
	}
}

#[cfg(not(unix))]
pub fn raise_fd_limit() {}

#[cfg(all(test, unix))]
mod tests;
