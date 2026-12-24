// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::{Bound, ControlFlow};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::EntryKind;
use reifydb_model::common::CommitVersion;
use reifydb_value::{byte_size::ByteSize, util::cowvec::CowVec};
use tracing::instrument;

use crate::{
	entry::entry_bytes,
	storage::{Read, Write},
	store::CommitStore,
};

type EvictablePersist = Vec<(EncodedKey, CommitVersion, Option<CowVec<u8>>)>;
type EvictableDrop = Vec<(EncodedKey, CommitVersion)>;

impl<R: Read + Write> CommitStore<R> {
	#[instrument(name = "store::commit::collect_evictable_below", level = "trace", skip_all, fields(table = ?table, cutoff = cutoff.0))]
	pub fn collect_evictable_below(
		&self,
		table: EntryKind,
		cutoff: CommitVersion,
		budget: ByteSize,
		start: Option<&EncodedKey>,
	) -> (EvictablePersist, EvictableDrop, ByteSize, Option<EncodedKey>) {
		self.collect_below(table, cutoff, budget, start, Newest::Drop)
	}

	#[instrument(name = "store::commit::collect_dead_versions_below", level = "trace", skip_all, fields(table = ?table, cutoff = cutoff.0))]
	pub fn collect_dead_versions_below(
		&self,
		table: EntryKind,
		cutoff: CommitVersion,
		budget: ByteSize,
		start: Option<&EncodedKey>,
	) -> (EvictablePersist, EvictableDrop, ByteSize, Option<EncodedKey>) {
		self.collect_below(table, cutoff, budget, start, Newest::KeepLive)
	}

	fn collect_below(
		&self,
		table: EntryKind,
		cutoff: CommitVersion,
		budget: ByteSize,
		start: Option<&EncodedKey>,
		newest: Newest,
	) -> (EvictablePersist, EvictableDrop, ByteSize, Option<EncodedKey>) {
		let Some(entry) = self.0.entries.get(&table) else {
			return (Vec::new(), Vec::new(), ByteSize::ZERO, None);
		};
		if entry.rows.stats().active_oldest.is_some_and(|oldest| oldest <= cutoff) {
			entry.rows.close();
			entry.rows.merge(
				self.0.config.merge_fan_in,
				self.0.config.merge_cap,
				self.0.config.close_threshold,
				0,
			);
		}

		let budget = budget.as_bytes();
		let mut consumed = 0u64;
		let mut to_persist: EvictablePersist = Vec::new();
		let mut to_drop: EvictableDrop = Vec::new();
		let mut next = None;
		let from = start.map_or(Bound::Unbounded, |key| Bound::Included(key.as_slice()));

		entry.rows.scan_closed(from, Bound::Unbounded, cutoff, |key, versions| {
			let Some(visible) = versions.iter().position(|(version, _)| *version <= cutoff) else {
				return ControlFlow::Continue(());
			};
			let dead_from = match newest {
				Newest::Drop => visible,
				Newest::KeepLive if versions[visible].1.is_some() => visible + 1,
				Newest::KeepLive => visible,
			};
			if dead_from == versions.len() {
				return ControlFlow::Continue(());
			}
			if !to_drop.is_empty() && consumed >= budget {
				next = Some(key.clone());
				return ControlFlow::Break(());
			}
			if newest == Newest::Drop {
				let (version, value) = versions[visible];
				to_persist.push((key.clone(), version, value.clone()));
			}
			for (version, value) in &versions[dead_from..] {
				consumed += entry_bytes(key, value);
				to_drop.push((key.clone(), *version));
			}
			ControlFlow::Continue(())
		});

		(to_persist, to_drop, ByteSize::from_bytes(consumed), next)
	}
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Newest {
	Drop,
	KeepLive,
}
