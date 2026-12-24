// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod config;
pub mod daba;
pub mod pane;
pub mod publish;
pub mod tumbling;

use reifydb_codec::{
	key::{decode_u64_asc, encode_u64_asc, encoded::EncodedKey},
	row::operator::state::{StateCodec, encode},
};
use reifydb_model::{
	key::{
		operator::{
			keyspace::window::Emit,
			state::{
				GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId,
				group_key::IntoGroupStateKey,
			},
		},
		typed::direction::Asc,
	},
	metrics::heap::HeapSize,
	state::{timer::StateStore, typed::typed_key},
};
use reifydb_value::{
	error::ValueError,
	util::hash::{Hash128, xxh3_128},
	value::{datetime::DateTime, row_number::RowNumber},
};
use tracing::debug;

use crate::window::span::WindowSpan;

pub trait SealOrder {
	fn earliest_seal(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError>;

	fn watch_seal(&mut self);

	fn take_seal_before(&mut self) -> Option<Option<u64>>;
}

pub struct WindowReindex<'a, G, S> {
	pub group: &'a G,
	pub window_start: S,
	pub id: GroupId,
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

pub(crate) fn group_hash<G: StateCodec>(group: &G) -> Result<Hash128, ValueError> {
	Ok(xxh3_128(encode(group)?.body()))
}
