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
			state::{GroupId, GroupStateKey, IntoGroupStateKey, KeyspaceId, OperatorStateKey},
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

use crate::{
	operator::state_access::remove,
	window::span::WindowSpan,
};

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

const META_SWEEP_PAGE: usize = 1024;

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
			Self::Host => host,
			Self::Guest => guest,
		}
	}

	fn suffix(&self, slot: &EncodedKey) -> Vec<u8> {
		match self {
			Self::Host => slot.as_bytes().to_vec(),
			Self::Guest => xxh3_128(slot.as_bytes()).0.to_be_bytes().to_vec(),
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
mod meta_sweep_tests {
	use reifydb_codec::row::operator::state::decode;
	use reifydb_macro::operator_state;

	use super::*;
	use crate::{
		factory::coord::event_coord_at_millis,
		operator::{
			state::{mock::MockStore, seal::coord::Coord},
			state_access::set,
		},
		window::{coord::ByDateTime, span::Slot},
	};

	fn meta_key(index: u32) -> MetaKey {
		// Built through the production constructor so the fixture can never seed a key shape the
		// typed sweep would refuse to read back.
		meta_key_for(Hash128::from(index as u128))
	}

	#[operator_state]
	#[derive(Debug, Clone)]
	struct GroupMeta<S> {
		high_water: Option<S>,
	}

	impl<S> HeapSize for GroupMeta<S> {
		fn heap_size(&self) -> usize {
			0
		}
	}

	fn sweep_stale(sweep: &mut MetaSweep, store: &mut MockStore, threshold: u64) -> usize {
		// The fate must come from the stored high water alone, otherwise the sweep under test differs from a real one.
		sweep.sweep_with(store, threshold, |_, _, bytes| {
			let high_water = decode::<GroupMeta<ByDateTime>>(bytes)?.high_water;
			Ok(match high_water.map(|hw| hw.order_key().to_order()) {
				Some(hw) if hw < threshold => MetaFate::Stale,
				Some(hw) => MetaFate::Survives(hw),
				None => MetaFate::Ignored,
			})
		})
		.unwrap()
	}

	fn seed(store: &mut MockStore, count: u32, high_water: impl Fn(u32) -> ByDateTime) {
		for index in 0..count {
			set(
				store,
				vec![(
					meta_key(index),
					GroupMeta {
						high_water: Some(high_water(index)),
					},
				)],
			)
			.expect("seeding a group meta must succeed");
		}
	}

	#[test]
	fn a_meta_sweep_stops_at_one_page_and_resumes_past_its_cursor() {
		// The sweep runs on every window apply over a keyspace that grows with the group count, so
		// one call must never walk more than a page. Without the parked cursor the next call
		// restarts at the first key and the tail is never reached at all.
		let mut store = MockStore::default();
		let total = META_SWEEP_PAGE as u32 + 3;
		seed(&mut store, total, |_| event_coord_at_millis(200));

		let mut sweep = MetaSweep::default();
		let threshold = event_coord_at_millis(50).to_order();

		assert_eq!(sweep_stale(&mut sweep, &mut store, threshold), 0);
		assert_eq!(store.rows_visited(), META_SWEEP_PAGE, "one call must visit at most one page");

		assert_eq!(sweep_stale(&mut sweep, &mut store, threshold), 0);
		assert_eq!(
			store.rows_visited(),
			total as usize,
			"the next call must resume past the cursor rather than rescan the first page"
		);
	}

	#[test]
	fn a_paged_meta_sweep_publishes_the_low_water_of_every_page_it_walked() {
		// The low-water guard skips the whole scan while the smallest surviving high water is at or
		// above the threshold. A pass that spans several pages must fold every page into that
		// minimum: publishing only the final page's minimum makes the guard skip a group that has
		// since gone stale, and its meta then leaks forever.
		let mut store = MockStore::default();
		let total = META_SWEEP_PAGE as u32 + 3;
		seed(&mut store, total, |index| {
			if index == 0 {
				event_coord_at_millis(100)
			} else {
				event_coord_at_millis(200)
			}
		});

		let mut sweep = MetaSweep::default();
		let early = event_coord_at_millis(50).to_order();
		assert_eq!(sweep_stale(&mut sweep, &mut store, early), 0);
		assert_eq!(sweep_stale(&mut sweep, &mut store, early), 0);

		let walked = store.rows_visited();
		assert_eq!(
			sweep_stale(&mut sweep, &mut store, event_coord_at_millis(90).to_order()),
			0
		);
		assert_eq!(
			store.rows_visited(),
			walked,
			"a completed revolution must publish a low water the guard can skip on"
		);

		// Driven to the end of the revolution rather than one page: which page holds the stale group
		// is a property of the key order, and the guarantee under test is that a revolution reaches it.
		let mut forgotten = 0;
		for _ in 0..2 {
			forgotten += sweep_stale(&mut sweep, &mut store, event_coord_at_millis(150).to_order());
		}
		assert_eq!(
			forgotten, 1,
			"the group whose high water sits below the threshold is stale and must be forgotten"
		);
	}
}
