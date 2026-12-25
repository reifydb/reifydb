// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeMap,
	fmt::Debug,
	hash::Hash,
	marker::PhantomData,
	mem::{replace, swap},
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		operator::state::{OperatorState, StateCodec, decode},
		pod::EncodedPodRow,
	},
};
use reifydb_macro::operator_state;
use reifydb_model::{
	key::operator::{
		keyspace::due::{TumblingSeal, TumblingSealSuffix},
		state::{GroupStateKey, group::GroupId},
	},
	metrics::heap::HeapSize,
	state::{operator_queue::DueOperatorQueue, timer::StateStore},
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	util::hash::Hash128,
	value::{datetime::DateTime, row_number::RowNumber},
};
use rustc_hash::FxHashSet;

use crate::{
	accumulator::{AccumulatorEvents, CountedAccumulator, WindowAccumulator},
	engine::{
		KeyspaceFamily, SealOrder, WindowReindex, WindowResult,
		config::WindowEngineConfig,
		group_hash, note_when_due_capped,
		tumbling::{
			home::SlotHome,
			stage::{Fold, NoCarry, PlainFold, Settle, Stage},
		},
	},
	span::{WindowAnchor, WindowSpan},
	state::{due::tumbling_seal_key, forget_pass::Forgetter},
};

const OPENED_PER_ROW: usize = 512;

mod events;
pub mod home;
pub mod stage;

pub struct RoutedWindow<G, S, X> {
	pub group: G,
	pub span: WindowSpan<S>,
	pub events: AccumulatorEvents<X>,
	pub latest: Option<S>,
}

pub struct RoutedWindows<G, S, X> {
	pub windows: Vec<RoutedWindow<G, S, X>>,
}

pub(crate) struct ResolvedSlot {
	pub(crate) group: GroupId,
	pub(crate) key: EncodedKey,
}

pub(crate) struct PendingEmit<G, S, Output> {
	group_id: GroupId,
	group: G,
	span: WindowSpan<S>,
	value: Output,
	prior: Option<Output>,
	withdraw: bool,
}

#[operator_state]
#[derive(Debug, Clone)]
pub struct WindowSlot<A, X = ()> {
	pub row: Option<RowNumber>,
	pub first_time: DateTime,
	pub acc: CountedAccumulator<A>,
	pub extra: X,
}

impl<A: HeapSize, X: HeapSize> HeapSize for WindowSlot<A, X> {
	fn heap_size(&self) -> usize {
		self.acc.heap_size() + self.extra.heap_size()
	}
}

#[operator_state]
#[derive(Clone)]
pub struct TumblingIndexEntry {
	pub(crate) groups: Vec<GroupId>,
}

impl TumblingIndexEntry {
	pub fn groups(&self) -> &[GroupId] {
		&self.groups
	}
}

pub(crate) fn opened_index_rows(opened: &[(u64, GroupId)]) -> Vec<(TumblingSealSuffix, TumblingIndexEntry)> {
	let mut by_start: BTreeMap<u64, Vec<GroupId>> = BTreeMap::new();
	for (start, id) in opened {
		by_start.entry(*start).or_default().push(*id);
	}
	let mut sets = Vec::new();
	for (start, ids) in by_start {
		for groups in ids.chunks(OPENED_PER_ROW) {
			sets.push((
				tumbling_seal_key(start, groups[0].partition(), start),
				TumblingIndexEntry {
					groups: groups.to_vec(),
				},
			));
		}
	}
	sets
}

impl<G, S, Accumulator, St> Forgetter for TumblingEngine<G, S, Accumulator, St>
where
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
	St: Stage,
{
	fn forget(
		&mut self,
		store: &mut dyn StateStore,
		rows: &[(GroupStateKey, EncodedPodRow)],
	) -> Result<(), ValueError> {
		self.home.forget(store, self.family, rows)
	}
}

#[derive(Clone, Copy)]
enum SealWatch {
	Off,
	Watching,
	Held(Option<u64>),
}

pub struct TumblingEngine<G, S, Accumulator, St: Stage = NoCarry> {
	family: KeyspaceFamily,
	due_batch: usize,
	dropped_retractions: u64,
	opened: Vec<usize>,
	carried_in_change: FxHashSet<Hash128>,
	seals: bool,
	seal_watch: SealWatch,
	home: SlotHome<Accumulator, St>,
	_pd: PhantomData<(G, S, Accumulator)>,
}

impl<G, S, Accumulator, St: Stage> TumblingEngine<G, S, Accumulator, St> {
	pub fn swap_home(&mut self, home: &mut SlotHome<Accumulator, St>) {
		swap(&mut self.home, home);
	}
}

impl<G, S, Accumulator: WindowAccumulator, St: Stage> TumblingEngine<G, S, Accumulator, St> {
	pub(crate) fn seal_below(&mut self, order: u64) {
		self.home.seal_below(order);
	}

	pub(crate) fn never_seals(&mut self) {
		self.seals = false;
	}
}

impl<G, S, Accumulator, St> SealOrder for TumblingEngine<G, S, Accumulator, St>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
	G: StateCodec,
	St: Stage,
{
	fn earliest_seal(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError> {
		TumblingEngine::earliest_seal(self, store)
	}

	fn watch_seal(&mut self) {
		self.seal_watch = SealWatch::Watching;
	}

	fn take_seal_before(&mut self) -> Option<Option<u64>> {
		match replace(&mut self.seal_watch, SealWatch::Off) {
			SealWatch::Held(before) => Some(before),
			SealWatch::Off | SealWatch::Watching => None,
		}
	}
}

impl<G, S, Accumulator> TumblingEngine<G, S, Accumulator>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
	G: StateCodec,
{
	pub fn new(config: WindowEngineConfig) -> Self {
		Self::staged(config)
	}

	pub fn apply<K, NA>(
		&mut self,
		store: &mut dyn StateStore,
		windows: &[RoutedWindow<G, S, Accumulator::Contributions>],
		slot_key: K,
		new_accumulator: NA,
	) -> Result<Vec<WindowResult<G, S, Accumulator::Output>>, ValueError>
	where
		K: Fn(&G, S) -> (GroupId, EncodedKey),
		NA: Fn() -> Accumulator,
	{
		self.apply_with(store, windows, slot_key, &PlainFold::new(new_accumulator))
	}

	pub fn apply_settled<K, NA, SE>(
		&mut self,
		store: &mut dyn StateStore,
		windows: &[RoutedWindow<G, S, Accumulator::Contributions>],
		slot_key: K,
		new_accumulator: NA,
		settle: SE,
	) -> Result<Vec<WindowResult<G, S, Accumulator::Output>>, ValueError>
	where
		K: Fn(&G, S) -> (GroupId, EncodedKey),
		NA: Fn() -> Accumulator,
		SE: Settle<Accumulator>,
	{
		self.apply_with(store, windows, slot_key, &PlainFold::settled(new_accumulator, settle))
	}
}

impl<G, S, Accumulator, St> TumblingEngine<G, S, Accumulator, St>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
	G: StateCodec,
	St: Stage,
{
	pub fn staged(config: WindowEngineConfig) -> Self {
		Self {
			family: config.family(),
			due_batch: config.due_batch(),
			dropped_retractions: 0,
			opened: Vec::new(),
			carried_in_change: FxHashSet::default(),
			seals: true,
			seal_watch: SealWatch::Off,
			home: SlotHome::default(),
			_pd: PhantomData,
		}
	}

	pub fn dropped_retractions(&self) -> u64 {
		self.dropped_retractions
	}

	pub fn opened(&self) -> &[usize] {
		&self.opened
	}

	pub fn reindex_windows(
		&mut self,
		store: &mut dyn StateStore,
		entries: &[WindowReindex<'_, G, S>],
	) -> Result<(), ValueError> {
		let mut drops = Vec::new();
		let mut sets = Vec::new();
		for entry in entries.iter().filter(|entry| entry.prior != entry.new) {
			let owner = group_hash(entry.group)?;
			let order = entry.window_start.order_key().to_order();
			if let Some(old) = entry.prior {
				drops.push(tumbling_seal_key(old, owner, order));
			}
			if let Some(new) = entry.new {
				sets.push((
					tumbling_seal_key(new, owner, order),
					TumblingIndexEntry {
						groups: vec![entry.id],
					}
					.encode_state()?,
				));
			}
		}
		if drops.is_empty() && sets.is_empty() {
			return Ok(());
		}
		self.hold_seal_before(store)?;
		DueOperatorQueue::<TumblingSeal>::remove(store, &drops)?;
		DueOperatorQueue::<TumblingSeal>::arm(store, sets)
	}

	pub fn index_opened(
		&mut self,
		store: &mut dyn StateStore,
		opened: &[(u64, GroupId)],
	) -> Result<(), ValueError> {
		if !self.seals {
			return Ok(());
		}
		let mut rows = Vec::with_capacity(opened.len());
		for (key, entry) in opened_index_rows(opened) {
			rows.push((key, entry.encode_state()?));
		}
		if rows.is_empty() {
			return Ok(());
		}
		self.hold_seal_before(store)?;
		DueOperatorQueue::<TumblingSeal>::arm(store, rows)
	}

	fn hold_seal_before(&mut self, store: &mut dyn StateStore) -> Result<(), ValueError> {
		if matches!(self.seal_watch, SealWatch::Watching) {
			self.seal_watch = SealWatch::Held(self.earliest_seal(store)?);
		}
		Ok(())
	}

	pub fn apply_with<K, F>(
		&mut self,
		store: &mut dyn StateStore,
		windows: &[RoutedWindow<G, S, Accumulator::Contributions>],
		slot_key: K,
		fold: &F,
	) -> Result<Vec<WindowResult<G, S, F::Output>>, ValueError>
	where
		K: Fn(&G, S) -> (GroupId, EncodedKey),
		F: Fold<G, S, Accumulator, St>,
	{
		let resolved: Vec<ResolvedSlot> = windows
			.iter()
			.map(|window| {
				let (group, key) = slot_key(&window.group, window.span.start);
				ResolvedSlot {
					group,
					key,
				}
			})
			.collect();
		self.apply_resolved(store, windows, &resolved, fold)
	}

	pub(crate) fn apply_resolved<F>(
		&mut self,
		store: &mut dyn StateStore,
		windows: &[RoutedWindow<G, S, Accumulator::Contributions>],
		resolved: &[ResolvedSlot],
		fold: &F,
	) -> Result<Vec<WindowResult<G, S, F::Output>>, ValueError>
	where
		F: Fold<G, S, Accumulator, St>,
	{
		self.dropped_retractions = 0;
		self.opened.clear();
		if !store.batch_place().continues {
			self.carried_in_change.clear();
		}
		if windows.is_empty() {
			return Ok(Vec::new());
		}
		reifydb_assertions! {
			let routed = windows.len();
			let slots = resolved.len();
			assert!(
				routed == slots,
				"every routed window must have exactly one resolved slot at its own place; a missing one \
				 folds the events of a window into the state of another (windows={routed}, slots={slots})"
			);
		}
		self.apply_events(store, windows, resolved, fold)
	}

	pub fn seal_due_within(
		&mut self,
		store: &mut dyn StateStore,
		threshold: u64,
		budget: usize,
	) -> Result<Vec<GroupId>, ValueError> {
		let due = DueOperatorQueue::<TumblingSeal>::pop_due(store, &threshold, budget)?;
		let mut out: Vec<GroupId> = Vec::with_capacity(due.len());
		for (_, row) in &due {
			out.extend(decode::<TumblingIndexEntry>(row)?.groups);
		}
		self.home.sealed(threshold, &out);
		note_when_due_capped(due.len(), self.due_batch);
		Ok(out)
	}

	pub fn earliest_seal(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError> {
		Ok(DueOperatorQueue::<TumblingSeal>::earliest(store)?.map(|key| key.threshold.0))
	}
}

#[cfg(test)]
mod tests;
