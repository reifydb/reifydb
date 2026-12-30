// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::ControlFlow;

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use reifydb_core::interface::store::EntryKind;
use reifydb_model::{common::CommitVersion, lifecycle::progress::Progress};
use tracing::instrument;

use crate::{
	storage::{Read, Remove},
	store::CommitStore,
};

impl<R: Remove> CommitStore<R> {
	#[instrument(name = "store::commit::remove_kind", level = "debug", skip(self), fields(kind = ?kind))]
	pub fn remove_kind(&self, kind: EntryKind) {
		self.0.entries.remove(&kind);
	}
}

impl<R: Read + Remove> CommitStore<R> {
	#[instrument(name = "store::commit::remove_range", level = "debug", skip(self, range), fields(kind = ?kind, batch = batch))]
	pub fn remove_range(&self, kind: EntryKind, range: &EncodedKeyRange, batch: usize) -> Progress {
		let Some(entry) = self.0.entries.get(&kind) else {
			return Progress::Exhausted;
		};
		let mut pairs: Vec<(EncodedKey, CommitVersion)> = Vec::new();
		let mut keys = 0;
		let mut more = false;
		entry.rows.scan(
			range.start.as_ref().map(|key| key.as_slice()),
			range.end.as_ref().map(|key| key.as_slice()),
			false,
			|key, versions| {
				if keys == batch {
					more = true;
					return ControlFlow::Break(());
				}
				keys += 1;
				pairs.extend(versions.iter().map(|(version, _)| (key.clone(), *version)));
				ControlFlow::Continue(())
			},
		);
		if !pairs.is_empty() {
			let (_, emptied) = entry.rows.remove(pairs);
			entry.unqueue(&emptied);
		}
		if more {
			Progress::Yielded
		} else {
			Progress::Exhausted
		}
	}
}
