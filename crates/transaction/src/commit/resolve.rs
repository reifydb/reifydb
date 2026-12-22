// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	mem::take,
};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	common::{CommitVersion, SourceVersion},
	delta::{Delta, RemoveVisibility, SetPre},
	key::any::TaggedKey,
	return_internal_error,
	wal::{CommitLayer, CommitRecord},
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{error::ValueError, reifydb_assertions};
use reifydb_wal::sync::WalMode;

use crate::{
	commit::{DeferredFlowCommit, DeferredFlowWrite},
	delta::{finalize_layers, optimize_deltas, persistent_layers, raw_layers},
	multi::types::DeltaEntry,
	wal::check_record_size,
};

pub(crate) struct ResolvedWrites {
	pub(crate) deltas: Vec<Delta>,
	pub(crate) layers: Vec<CommitLayer>,
	pub(crate) encoded: Option<Vec<u8>>,
}

impl DeferredFlowCommit {
	#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
	fn assert_known_rows(
		&self,
		writes: &[DeferredFlowWrite],
		known: &BTreeMap<TaggedKey, Option<EncodedBytes>>,
	) -> Result<(), ValueError> {
		reifydb_assertions! {
			let keys: Vec<TaggedKey> = writes
				.iter()
				.map(|write| match write {
					DeferredFlowWrite::Set {
						key,
						..
					}
					| DeferredFlowWrite::Remove {
						key,
						..
					} => key,
				})
				.filter(|key| known.contains_key(key))
				.cloned()
				.collect::<BTreeSet<TaggedKey>>()
				.into_iter()
				.collect();
			if !keys.is_empty() {
				let ctx = TransactionContext::system(self.multi.runtime_context());
				let found = self.multi.get(&ctx, &keys, self.read_version)?;
				for (key, found) in keys.iter().zip(found) {
					assert_eq!(
						known.get(key).and_then(Option::as_ref),
						found.map(|row| row.bytes).as_ref(),
						"a known stored row differs from the row in the store: {key:?}"
					);
				}
			}
		}
		Ok(())
	}

	pub(crate) fn resolve_writes(&mut self) -> Result<ResolvedWrites, ValueError> {
		let writes = take(&mut self.writes);
		let mut stored = take(&mut self.stored);
		self.assert_known_rows(&writes, &stored)?;
		let mut listed: BTreeSet<&TaggedKey> = BTreeSet::new();
		let mut keys: Vec<TaggedKey> = Vec::new();
		let mut absent: BTreeSet<TaggedKey> = BTreeSet::new();
		for write in &writes {
			let read = match write {
				DeferredFlowWrite::Set {
					key,
					absent: true,
					..
				} => {
					absent.insert(key.clone());
					None
				}
				DeferredFlowWrite::Set {
					key,
					absent: false,
					..
				} => Some(key),
				DeferredFlowWrite::Remove {
					key,
					visibility: RemoveVisibility::Announced | RemoveVisibility::Unobserved,
				} => Some(key),
				DeferredFlowWrite::Remove {
					visibility: RemoveVisibility::Silent,
					..
				} => None,
			};
			if let Some(key) = read
				&& !stored.contains_key(key) && listed.insert(key)
			{
				keys.push(key.clone());
			}
		}
		if !keys.is_empty() {
			let ctx = TransactionContext::system(self.multi.runtime_context());
			let found = self.multi.get(&ctx, &keys, self.read_version)?;
			stored.extend(keys
				.into_iter()
				.zip(found)
				.map(|(key, found)| (key, found.map(|row| row.bytes))));
		}
		let mut pending: BTreeMap<TaggedKey, Option<EncodedBytes>> = BTreeMap::new();
		let mut committed: BTreeMap<TaggedKey, EncodedBytes> = BTreeMap::new();
		let mut entries: Vec<DeltaEntry> = Vec::with_capacity(writes.len());
		for write in writes {
			let delta = match write {
				DeferredFlowWrite::Set {
					key,
					bytes,
					..
				} => {
					pending.insert(key.clone(), Some(bytes.clone()));
					Delta::Set {
						key,
						bytes,
						pre: SetPre::Unknown,
					}
				}
				DeferredFlowWrite::Remove {
					key,
					visibility,
				} => {
					let in_batch = pending.get(&key).cloned();
					let in_store = stored.get(&key).cloned().flatten();
					if matches!(in_batch, Some(Some(_)))
						&& let Some(bytes) = &in_store
					{
						committed.insert(key.clone(), bytes.clone());
					}
					pending.insert(key.clone(), None);
					let seen = match in_batch {
						Some(value) => value,
						None => in_store,
					};
					match (visibility, seen) {
						(RemoveVisibility::Silent, _) | (_, None) => Delta::remove_silent(key),
						(RemoveVisibility::Announced, Some(bytes)) => {
							Delta::remove_announced(key, bytes)
						}
						(RemoveVisibility::Unobserved, Some(bytes)) => {
							Delta::remove_unobserved(key, bytes)
						}
					}
				}
			};
			entries.push(DeltaEntry {
				delta,
				version: self.read_version,
			});
		}
		let raw = raw_layers(&entries, &self.layer_marks, &BTreeSet::new());
		let mut deltas = optimize_deltas(entries.into_iter().map(|entry| entry.delta), &committed);
		for delta in &mut deltas {
			if let Delta::Set {
				key,
				pre,
				..
			} = delta && matches!(pre, SetPre::Unknown)
			{
				*pre = match stored.get(key) {
					Some(Some(bytes)) => SetPre::Present(bytes.clone()),
					Some(None) => SetPre::Absent,
					None if absent.contains(key) => SetPre::Absent,
					None => return_internal_error!(
						"a deferred flow commit set {:?} without reading its old value",
						key
					),
				};
			}
		}
		let layers = finalize_layers(&raw, &deltas);
		let oracle = self.multi.tm.oracle();
		let encoded = if oracle.wal.mode() == WalMode::Off {
			None
		} else {
			let store = &self.multi.store;
			let persistent: Vec<&Delta> =
				deltas.iter().filter(|delta| store.is_persistent(delta.key())).collect();
			let logged = persistent_layers(&layers, |key| store.is_persistent(key));
			let mut buf = Vec::new();
			CommitRecord::encode_refs(
				CommitVersion(0),
				SourceVersion(0),
				&persistent,
				&self.operator,
				&logged,
				&mut buf,
			);
			check_record_size(&oracle.wal, &buf)?;
			Some(buf)
		};
		Ok(ResolvedWrites {
			deltas,
			layers,
			encoded,
		})
	}
}
