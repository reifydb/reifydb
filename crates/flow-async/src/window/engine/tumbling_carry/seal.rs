// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, hash::Hash};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{
		operator::state::{OperatorState, StateCodec, decode, decode_body},
		pod::EncodedPodRow,
	},
};
use reifydb_core::{
	internal_err,
	key::operator::state::{GroupStateKey, group::GroupId, group_key::IntoGroupStateKey},
	metrics::heap::HeapSize,
	state::timer::StateStore,
};
use reifydb_value::{error::ValueError, util::hash::Hash128};

use crate::{
	operator::{
		state::{forget_pass::enqueue_forgotten, seal::rule::is_sealed},
		state_access::{batch, set},
	},
	window::{
		accumulator::WindowAccumulator,
		engine::{
			MetaFate, MetaKey, WindowStateKey, group_hash, meta_key_for,
			tumbling_carry::{CarryDue, CarryMeta, TumblingCarryEngine, carry_due_owner, move_carry_due},
		},
		span::WindowAnchor,
	},
};

impl<G, S, Accumulator, Carry, Output> TumblingCarryEngine<G, S, Accumulator, Carry, Output>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
	Carry: Clone + Debug,
	Output: Clone + Debug,
	G: StateCodec,
	S: HeapSize,
	Carry: HeapSize,
	Output: HeapSize,
	CarryMeta<S, Carry, Output>: OperatorState,
{
	pub fn seal_due<K>(
		&mut self,
		store: &mut dyn StateStore,
		first_admitted: S,
		row_key: K,
	) -> Result<usize, ValueError>
	where
		K: Fn(&G, S) -> EncodedKey,
	{
		let family = self.family;
		let idle_forget = self.idle_forget;
		let threshold = first_admitted.to_order();
		let mut doomed: Vec<GroupStateKey> = Vec::new();
		let mut groups: Vec<GroupId> = Vec::new();
		if let Some(below) = threshold.checked_sub(1) {
			let due: Vec<(GroupStateKey, CarryDue)> = self.seal.due(store, below, usize::MAX)?;
			let mut owners: Vec<Hash128> = Vec::with_capacity(due.len());
			for (key, _) in &due {
				owners.push(carry_due_owner(key)?);
			}
			let meta_keys: Vec<MetaKey> = owners.iter().map(|owner| meta_key_for(*owner)).collect();
			let mut metas = batch::<_, CarryMeta<S, Carry, Output>>(store, &meta_keys)?;
			let mut moves: Vec<(Hash128, Option<S>, Option<S>)> = Vec::with_capacity(owners.len());
			for (slot, owner) in owners.iter().enumerate() {
				let Some(mut meta) = metas.value(slot)? else {
					return internal_err!(
						"a carry due row names a group with no meta; its windows can never seal"
					);
				};
				let before = meta.windows.keys().next().copied();
				let sealed: Vec<S> = meta
					.windows
					.keys()
					.copied()
					.take_while(|first| is_sealed(*first, first_admitted))
					.collect();
				if !sealed.is_empty() {
					let recorded = meta
						.group
						.clone()
						.expect("a carry meta with live windows records its group");
					let group: G = decode_body(&EncodedPodRow::new(&recorded))?;
					Self::fold_windows(&mut meta, &sealed);
					for first in sealed {
						let slot_key = row_key(&group, first);
						let id = GroupId::of(&slot_key);
						doomed.push((&WindowStateKey::new(family, id, slot_key))
							.into_group_state_key());
						groups.push(id);
					}
					metas.set(slot, &meta)?;
				}
				moves.push((*owner, before, meta.windows.keys().next().copied()));
			}
			metas.commit(store)?;
			move_carry_due(store, &mut self.seal, &mut self.earliest, moves)?;
			self.seal.settle(store)?;
		}
		let mut dropped = 0;
		if idle_forget.is_some() {
			dropped = self.sweep_idle(store, first_admitted, &row_key, &mut doomed, &mut groups)?;
		}
		if store.state_forgets_groups() {
			enqueue_forgotten(store, &groups)?;
		} else {
			if !doomed.is_empty() {
				store.state_remove(&doomed)?;
			}
		}
		Ok(dropped)
	}

	pub fn earliest_seal(&mut self, store: &mut dyn StateStore) -> Result<Option<u64>, ValueError> {
		if let Some(known) = self.earliest {
			return Ok(known);
		}
		let earliest = self.seal.earliest(store)?;
		self.earliest = Some(earliest);
		Ok(earliest)
	}

	fn sweep_idle<K>(
		&mut self,
		store: &mut dyn StateStore,
		first_admitted: S,
		row_key: &K,
		doomed: &mut Vec<GroupStateKey>,
		groups: &mut Vec<GroupId>,
	) -> Result<usize, ValueError>
	where
		K: Fn(&G, S) -> EncodedKey,
	{
		let family = self.family;
		let idle_forget = self.idle_forget;
		let threshold = first_admitted.to_order();
		let seal = &mut self.seal;
		let earliest = &mut self.earliest;
		self.meta_sweep.sweep_with(store, threshold, |store, key, bytes| {
			let mut meta = decode::<CarryMeta<S, Carry, Output>>(bytes)?;
			let before = meta.windows.keys().next().copied();
			let sealed: Vec<S> = meta
				.windows
				.keys()
				.copied()
				.take_while(|first| is_sealed(*first, first_admitted))
				.collect();
			let folded = !sealed.is_empty();
			if folded {
				let recorded =
					meta.group.clone().expect("a carry meta with live windows records its group");
				let group: G = decode_body(&EncodedPodRow::new(&recorded))?;
				Self::fold_windows(&mut meta, &sealed);
				let after = meta.windows.keys().next().copied();
				move_carry_due(store, seal, earliest, vec![(group_hash(&group)?, before, after)])?;
				for first in sealed {
					let slot = row_key(&group, first);
					let id = GroupId::of(&slot);
					doomed.push((&WindowStateKey::new(family, id, slot)).into_group_state_key());
					groups.push(id);
				}
			}
			let Some(high_water) = meta.high_water else {
				return Ok(MetaFate::Ignored);
			};
			let hw = high_water.order_key().to_order();
			if hw < threshold {
				let revisit =
					idle_forget.map_or(u64::MAX, |forget| high_water.add_span(forget).to_order());
				if revisit < threshold {
					return Ok(MetaFate::Stale);
				}
				if folded {
					set(store, vec![(key, meta)])?;
				}
				return Ok(MetaFate::Survives(revisit));
			}
			let earliest = meta.windows.keys().next().map_or(hw, |first| first.to_order());
			if folded {
				set(store, vec![(key, meta)])?;
			}
			Ok(MetaFate::Survives(earliest))
		})
	}

	pub(crate) fn fold_windows(meta: &mut CarryMeta<S, Carry, Output>, sealed: &[S]) {
		for first in sealed {
			let carry_out = meta.windows.remove(first).expect("sealed window entry present").carry_out;
			meta.immutable_up_to = Some(*first);
			meta.immutable_carry = carry_out;
		}
	}
}
