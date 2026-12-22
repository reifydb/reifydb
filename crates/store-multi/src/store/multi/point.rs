// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::atomic::Ordering, vec};

use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_core::{
	common::CommitVersion,
	delta::Delta,
	interface::{
		catalog::id::durability::Durability,
		store::{
			EntryKind, MultiVersionCommit, MultiVersionGet, MultiVersionGetPrevious, MultiVersionRow,
			StorageKey, storage_key,
		},
	},
	key::any::TaggedKey,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_store_commit::{TierBatch, VersionedGetResult};
use reifydb_value::{error::ValueError, util::cowvec::CowVec};
use tracing::instrument;

use crate::{
	store::{
		StandardMultiStore,
		multi::{
			classify_deltas,
			prepared::{PreparedCommit, PreparedTable},
		},
	},
	tier::TierStorage,
};

#[derive(Clone)]
struct ClassifiedKey<'a> {
	key: &'a EncodedKey,
	storage_key: Option<StorageKey>,
}

impl MultiVersionGet for StandardMultiStore {
	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		version: CommitVersion,
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		let encoded: Vec<EncodedKey> = keys.iter().map(TaggedKey::encode).collect();
		let found = self.get_versioned(ctx, &encoded, version)?;
		Ok(keys.iter()
			.zip(&encoded)
			.map(|(key, encoded)| match found.get(encoded) {
				Some(VersionedGetResult::Value {
					value,
					version,
				}) => Some(MultiVersionRow {
					key: key.clone(),
					bytes: EncodedBytes(value.clone()),
					version: *version,
				}),
				_ => None,
			})
			.collect())
	}
}

impl MultiVersionCommit for StandardMultiStore {
	#[instrument(name = "store::multi::commit", level = "debug", skip(self, deltas), fields(delta_count = deltas.len(), version = version.0))]
	fn commit(&self, deltas: CowVec<Delta>, version: CommitVersion) -> Result<(), ValueError> {
		self.commit_prepared(self.prepare_commit(&deltas), version)
	}
}
impl StandardMultiStore {
	pub fn prepare_commit(&self, deltas: &CowVec<Delta>) -> PreparedCommit {
		let tables = classify_deltas(deltas)
			.into_iter()
			.map(|(table, rows)| {
				let cached = table.durability() != Durability::Volatile;
				let range = match &self.range {
					Some(range) if cached => {
						range.prepare_invalidate(table, rows.iter().map(|(key, _)| key))
					}
					_ => Vec::new(),
				};
				let point = self.point.as_ref().filter(|_| cached).map(|point| {
					let keys: Vec<EncodedKey> = rows.iter().map(|(key, _)| key.clone()).collect();
					point.prepare_invalidate(table, &keys)
				});
				PreparedTable {
					table,
					rows,
					range,
					point,
				}
			})
			.collect();
		PreparedCommit {
			tables,
		}
	}

	pub fn commit_prepared(&self, prepared: PreparedCommit, version: CommitVersion) -> Result<(), ValueError> {
		let mut batches: TierBatch = HashMap::with_capacity(prepared.tables.len());
		for prepared in prepared.tables {
			if let Some(range) = &self.range {
				range.invalidate_prepared(prepared.table, &prepared.range);
			}
			if let (Some(point), Some(placed)) = (&self.point, &prepared.point) {
				point.invalidate_prepared(prepared.table, placed);
			}
			batches.insert(prepared.table, prepared.rows);
		}
		self.write_batches(version, batches)
	}

	pub fn get_versioned(
		&self,
		ctx: &TransactionContext,
		keys: &[EncodedKey],
		version: CommitVersion,
	) -> Result<HashMap<EncodedKey, VersionedGetResult>, ValueError> {
		#[cfg(feature = "testing")]
		{
			let hooks = self.testing_hooks.read().clone();
			if let Some(hooks) = hooks {
				hooks.before_get(keys, version)?;
			}
		}
		let mut by_table: HashMap<EntryKind, Vec<ClassifiedKey<'_>>> = HashMap::new();
		for key in keys {
			let (table, storage_key) = storage_key(key);
			by_table.entry(table).or_default().push(ClassifiedKey {
				key,
				storage_key,
			});
		}

		let mut out: HashMap<EncodedKey, VersionedGetResult> = HashMap::new();
		for (table, table_keys) in by_table {
			let (commit_results, read_aligned, persistent_aligned) =
				self.probe_tiers(ctx, table, &table_keys, version)?;
			for (i, routed) in table_keys.iter().enumerate() {
				let resolved = match &commit_results[i] {
					VersionedGetResult::NotFound => match &read_aligned[i] {
						VersionedGetResult::NotFound => &persistent_aligned[i],
						found => found,
					},
					found => found,
				};
				out.insert(routed.key.clone(), resolved.clone());
			}
		}

		Ok(out)
	}

	#[inline]
	fn probe_tiers(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		table_keys: &[ClassifiedKey<'_>],
		version: CommitVersion,
	) -> Result<(Vec<VersionedGetResult>, Vec<VersionedGetResult>, Vec<VersionedGetResult>), ValueError> {
		let key_slices: Vec<&[u8]> = table_keys.iter().map(|routed| routed.key.as_ref()).collect();

		let commit_results = self.probe_commit_batch(ctx, table, &key_slices, version)?;
		let (read_aligned, persistent_aligned) = self.resolve_misses_through_read_and_persistent(
			ctx,
			table,
			table_keys,
			&key_slices,
			&commit_results,
			version,
		)?;

		Ok((commit_results, read_aligned, persistent_aligned))
	}

	#[inline]
	fn probe_commit_batch(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		key_slices: &[&[u8]],
		version: CommitVersion,
	) -> Result<Vec<VersionedGetResult>, ValueError> {
		TierStorage::get(&self.commit, ctx, table, key_slices, version)
	}

	#[inline]
	fn resolve_misses_through_read_and_persistent(
		&self,
		ctx: &TransactionContext,
		table: EntryKind,
		table_keys: &[ClassifiedKey<'_>],
		key_slices: &[&[u8]],
		commit_results: &[VersionedGetResult],
		version: CommitVersion,
	) -> Result<(Vec<VersionedGetResult>, Vec<VersionedGetResult>), ValueError> {
		let mut read_aligned = vec![VersionedGetResult::NotFound; key_slices.len()];
		if table.durability() == Durability::Volatile {
			let persistent_aligned = read_aligned.clone();
			return Ok((read_aligned, persistent_aligned));
		}
		let mut persistent_idx: Vec<usize> = Vec::new();
		let mut persistent_slices: Vec<&[u8]> = Vec::new();
		for (i, result) in commit_results.iter().enumerate() {
			if !matches!(result, VersionedGetResult::NotFound) {
				continue;
			}
			let read_hit = self
				.point
				.as_ref()
				.map(|c| c.get(table, table_keys[i].storage_key.clone(), table_keys[i].key, version))
				.unwrap_or(VersionedGetResult::NotFound);
			match read_hit {
				VersionedGetResult::Value {
					value,
					version: v,
				} => {
					read_aligned[i] = VersionedGetResult::Value {
						value,
						version: v,
					};
				}
				VersionedGetResult::Tombstone => {
					read_aligned[i] = VersionedGetResult::Tombstone;
				}
				VersionedGetResult::NotFound => {
					let maybe = match &self.persistent {
						Some(persistent) => {
							persistent.filter().may_contain((table, table_keys[i].key))
						}
						None => false,
					};
					if maybe {
						persistent_idx.push(i);
						persistent_slices.push(key_slices[i]);
					}
				}
			}
		}

		let mut persistent_aligned = vec![VersionedGetResult::NotFound; key_slices.len()];
		let mut filled = Vec::new();
		if !persistent_slices.is_empty()
			&& let Some(persistent) = &self.persistent
		{
			self.persistent_probes.fetch_add(persistent_slices.len() as u64, Ordering::Relaxed);
			let persistent_results = persistent.get(ctx, table, &persistent_slices, version)?;
			for (slot, result) in persistent_idx.into_iter().zip(persistent_results) {
				if matches!(result, VersionedGetResult::NotFound) {
					self.persistent_absent.fetch_add(1, Ordering::Relaxed);
				}
				if let VersionedGetResult::Value {
					value,
					version: v,
				} = &result && self.point.is_some()
				{
					filled.push((table_keys[slot].key.clone(), *v, Some(value.clone())));
				}
				persistent_aligned[slot] = result;
			}
		}
		if let Some(point) = &self.point
			&& !filled.is_empty()
		{
			point.insert(table, filled);
		}

		Ok((read_aligned, persistent_aligned))
	}

	#[inline]
	fn write_batches(&self, version: CommitVersion, batches: TierBatch) -> Result<(), ValueError> {
		self.commit.set(version, batches);
		Ok(())
	}
}
impl MultiVersionGetPrevious for StandardMultiStore {
	fn get_previous(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		before_version: CommitVersion,
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError> {
		if keys.is_empty() || before_version.0 == 0 {
			return Ok(keys.iter().map(|_| None).collect());
		}
		let encoded: Vec<EncodedKey> = keys.iter().map(TaggedKey::encode).collect();
		let found = self.get_versioned(ctx, &encoded, CommitVersion(before_version.0 - 1))?;
		Ok(keys.iter()
			.zip(&encoded)
			.map(|(key, encoded)| match found.get(encoded) {
				Some(VersionedGetResult::Value {
					value,
					version,
				}) => Some(MultiVersionRow {
					key: key.clone(),
					bytes: EncodedBytes(value.clone()),
					version: *version,
				}),
				_ => None,
			})
			.collect())
	}
}
