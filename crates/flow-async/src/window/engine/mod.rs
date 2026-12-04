// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod config;
pub mod daba;
pub mod pane;
pub mod publish;
pub mod tumbling;
pub mod tumbling_carry;

use std::{ops::Bound, slice::from_ref};

use reifydb_codec::{
	key::{decode_u64_asc, encode_u64_asc, encoded::EncodedKey},
	row::{
		operator::state::{StateCodec, encode},
		pod::EncodedPodRow,
	},
};
use reifydb_core::{
	key::{
		operator::{
			keyspace::window::{Emit, WindowMeta, WindowMetaSuffix},
			state::{
				GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId,
				group_key::IntoGroupStateKey,
			},
		},
		typed::direction::{Asc, Desc},
	},
	metrics::heap::HeapSize,
	state::{
		timer::StateStore,
		typed::{TypedStateStore, typed_key},
	},
};
use reifydb_value::{
	error::ValueError,
	util::hash::{Hash128, xxh3_128},
	value::{datetime::DateTime, row_number::RowNumber},
};
use tracing::debug;

use crate::{operator::state_access::remove, window::span::WindowSpan};

const META_SWEEP_PAGE: usize = 1024;

pub trait SealOrder {
	fn earliest_seal(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError>;
}

pub struct WindowReindex<'a, G, S> {
	pub group: &'a G,
	pub window_start: S,
	pub id: GroupId,
	pub slot_key: &'a EncodedKey,
	pub prior: Option<u64>,
	pub new: Option<u64>,
}

fn note_when_due_capped(handled: usize, due_batch: usize) {
	if handled >= due_batch {
		debug!(handled, due_batch, "due batch hit per-tick cap, backlog deferred to next tick");
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EmitKind {
	Insert,
	Update,
	Remove,
}

pub struct WindowResult<G, Coord, Output> {
	pub row_number: RowNumber,
	pub group: G,
	pub span: WindowSpan<Coord>,
	pub value: Output,
	pub prior: Option<Output>,
	pub kind: EmitKind,
	pub first_time: Option<DateTime>,
}

#[derive(Default)]
pub(crate) struct MetaSweep {
	low_water: Option<u64>,
	cursor: Option<WindowMetaSuffix>,
	surviving: Option<u64>,
}

pub(crate) enum MetaFate {
	Stale,
	Survives(u64),
	Ignored,
}

impl MetaSweep {
	pub(crate) fn lower_low_water(&mut self, high_water: u64) {
		self.low_water = self.low_water.map(|low| low.min(high_water));
		if self.cursor.is_some() {
			self.surviving = Some(self.surviving.map_or(high_water, |low| low.min(high_water)));
		}
	}

	pub(crate) fn sweep_with<V>(
		&mut self,
		store: &mut dyn StateStore,
		threshold: u64,
		mut visit: V,
	) -> Result<usize, ValueError>
	where
		V: FnMut(&mut dyn StateStore, MetaKey, &EncodedPodRow) -> Result<MetaFate, ValueError>,
	{
		if self.cursor.is_none() && self.low_water.is_some_and(|lw| lw >= threshold) {
			return Ok(0);
		}
		let cursor = self.cursor.take();
		let page = store.state_scan_in::<WindowMeta>(
			GroupId::ROOT,
			match &cursor {
				Some(key) => Bound::Excluded(key),
				None => Bound::Unbounded,
			},
			Some(META_SWEEP_PAGE),
		)?;
		let visited = page.len();
		let mut stale: Vec<MetaKey> = Vec::new();
		let mut surviving = self.surviving;
		let mut furthest: Option<WindowMetaSuffix> = None;
		for (suffix, bytes) in page {
			match visit(store, MetaKey(suffix), &bytes)? {
				MetaFate::Stale => stale.push(MetaKey(suffix)),
				MetaFate::Survives(low) => surviving = Some(surviving.map_or(low, |m| m.min(low))),
				MetaFate::Ignored => {}
			}
			furthest = Some(suffix);
		}
		if visited < META_SWEEP_PAGE {
			self.low_water = surviving;
			self.surviving = None;
		} else {
			self.low_water = None;
			self.surviving = surviving;
			self.cursor = furthest;
		}
		let count = stale.len();
		for key in &stale {
			remove(store, from_ref(key))?;
		}
		Ok(count)
	}
}

#[derive(Clone, Hash, PartialEq, Eq)]
pub struct MetaKey(pub WindowMetaSuffix);

impl HeapSize for MetaKey {
	fn heap_size(&self) -> usize {
		self.0.heap_size()
	}
}

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum KeyspaceFamily {
	Host,
	Guest,
}

impl KeyspaceFamily {
	fn keyspace(&self, host: KeyspaceId, guest: KeyspaceId) -> KeyspaceId {
		match self {
			KeyspaceFamily::Host => host,
			KeyspaceFamily::Guest => guest,
		}
	}

	fn suffix(&self, slot: &EncodedKey) -> Vec<u8> {
		match self {
			KeyspaceFamily::Host => slot.as_bytes().to_vec(),
			KeyspaceFamily::Guest => xxh3_128(slot.as_bytes()).0.to_be_bytes().to_vec(),
		}
	}
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
pub struct PaneKey {
	pub group: GroupId,
	pub pane: u64,
}

impl PaneKey {
	pub fn new(group: GroupId, pane: u64) -> Self {
		Self {
			group,
			pane,
		}
	}

	pub fn decode(key: &GroupStateKey) -> Option<(GroupId, u64)> {
		let (group, keyspace, suffix) = OperatorStateKey::decode_inner(key.as_encoded().as_bytes())?;
		if keyspace != KeyspaceId::ROLLING_PANE {
			return None;
		}
		Some((group, decode_u64_asc(suffix.try_into().ok()?)))
	}
}

impl HeapSize for PaneKey {
	fn heap_size(&self) -> usize {
		0
	}
}

impl IntoGroupStateKey for &PaneKey {
	fn into_group_state_key(self) -> GroupStateKey {
		OperatorStateKey::inner_encoded(
			self.group,
			KeyspaceId::ROLLING_PANE,
			encode_u64_asc(self.pane).to_vec(),
		)
	}
}

#[derive(Clone, Hash, PartialEq, Eq)]
pub struct WindowStateKey {
	pub family: KeyspaceFamily,
	pub group: GroupId,
	pub slot: EncodedKey,
}

impl WindowStateKey {
	pub fn new(family: KeyspaceFamily, group: GroupId, slot: EncodedKey) -> Self {
		Self {
			family,
			group,
			slot,
		}
	}
}

impl HeapSize for WindowStateKey {
	fn heap_size(&self) -> usize {
		self.slot.heap_size()
	}
}

impl IntoGroupStateKey for &WindowStateKey {
	fn into_group_state_key(self) -> GroupStateKey {
		OperatorStateKey::inner_encoded(
			self.group,
			self.family.keyspace(KeyspaceId::ACCUMULATOR, KeyspaceId::GUEST_ACCUMULATOR),
			self.family.suffix(&self.slot),
		)
	}
}

#[derive(Clone, Copy, Hash, PartialEq, Eq)]
pub struct EmitKey {
	pub group: GroupId,
	pub row: RowNumber,
}

impl EmitKey {
	pub fn new(group: GroupId, row: RowNumber) -> Self {
		Self {
			group,
			row,
		}
	}
}

impl HeapSize for EmitKey {
	fn heap_size(&self) -> usize {
		0
	}
}

impl IntoGroupStateKey for &EmitKey {
	fn into_group_state_key(self) -> GroupStateKey {
		typed_key::<Emit>(self.group, &Asc(self.row))
	}
}

impl IntoGroupStateKey for &MetaKey {
	fn into_group_state_key(self) -> GroupStateKey {
		typed_key::<WindowMeta>(GroupId::ROOT, &self.0)
	}
}

pub(crate) fn group_hash<G: StateCodec>(group: &G) -> Result<Hash128, ValueError> {
	Ok(xxh3_128(encode(group)?.body()))
}

pub fn meta_key_for(group: Hash128) -> MetaKey {
	MetaKey(WindowMetaSuffix {
		window: Desc(group),
	})
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealAnchor {
	WindowStart,
	LastEvent,
}

impl SealAnchor {
	pub fn of(&self, window_start: u64, last_event: Option<u64>) -> Option<u64> {
		match self {
			SealAnchor::WindowStart => Some(window_start),
			SealAnchor::LastEvent => last_event,
		}
	}
}

#[cfg(test)]
mod tests;
