// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::atomic::Ordering;

use libc::{SIGTERM, raise};
use reifydb::value::value::duration::Duration;
use tokio::time::timeout;

use super::{PROBE_SHUTDOWN, await_termination_signal, install_probe_signal_handlers};

#[tokio::test]
async fn termination_signal_flips_the_flag_and_wakes_the_waiter() {
	// The standalone probe's graceful stop hinges on a real OS signal flipping the
	// flag the poll loop watches. Install the handlers, raise SIGTERM at ourselves -
	// the handler only stores an atomic, so it does not terminate the test - and
	// require await_termination_signal to observe it and return. If the handler is
	// misinstalled or the poll never checks the flag, this hangs and the timeout fails.
	assert!(!PROBE_SHUTDOWN.load(Ordering::SeqCst), "flag must start clear");
	install_probe_signal_handlers();

	// SAFETY: raising a signal whose handler we just installed; that handler is
	// async-signal-safe and does not terminate the process.
	unsafe {
		raise(SIGTERM);
	}

	let wait = timeout(Duration::from_seconds(2).unwrap().to_std(), await_termination_signal());
	wait.await.expect("await_termination_signal must return after SIGTERM");
	assert!(PROBE_SHUTDOWN.load(Ordering::SeqCst), "SIGTERM must set the shutdown flag");
}
