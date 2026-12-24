// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_model::common::CommitVersion;
use tracing::{debug, instrument};

use super::CommittedWindow;

#[instrument(name = "transaction::oracle::cleanup", level = "trace", skip(time_windows, evicted_up_through, evicted), fields(window_count = time_windows.len(), safe_evict_below = %safe_evict_below))]
pub(crate) fn cleanup_old_windows(
	time_windows: &mut BTreeMap<CommitVersion, CommittedWindow>,
	evicted_up_through: &mut CommitVersion,
	safe_evict_below: CommitVersion,
	evicted: &mut Vec<CommittedWindow>,
) {
	let mut removed = 0usize;
	while let Some((&start, window)) = time_windows.iter().next() {
		if window.version_max() > safe_evict_below {
			break;
		}
		let Some(window) = time_windows.remove(&start) else {
			break;
		};
		*evicted_up_through = (*evicted_up_through).max(window.version_max());
		evicted.push(window);
		removed += 1;
	}

	if removed > 0 {
		debug!(removed, "evicted old windows");
	}
}
