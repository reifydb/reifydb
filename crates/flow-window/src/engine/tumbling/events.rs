// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, hash::Hash};

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::StateCodec};
use reifydb_model::{internal_err, key::operator::state::group::GroupId, state::timer::StateStore};
use reifydb_value::{error::ValueError, reifydb_assertions, value::row_number::RowNumber};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::{
	accumulator::WindowAccumulator,
	engine::{
		EmitKind, WindowResult, WindowStateKey,
		tumbling::{
			ResolvedSlot, RoutedWindow, TumblingEngine,
			stage::{Claimed, Fold, FoldBatch, Folded, Stage},
		},
	},
	span::WindowAnchor,
};

impl<G, S, Accumulator, St> TumblingEngine<G, S, Accumulator, St>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
	G: StateCodec,
	St: Stage,
{
	pub(crate) fn apply_events<F>(
		&mut self,
		store: &mut dyn StateStore,
		windows: &[RoutedWindow<G, S, Accumulator::Contributions>],
		resolved: &[ResolvedSlot],
		fold: &F,
	) -> Result<Vec<WindowResult<G, S, F::Output>>, ValueError>
	where
		F: Fold<G, S, Accumulator, St>,
	{
		let mut keys: Vec<WindowStateKey> = Vec::with_capacity(resolved.len());
		let mut claimed: FxHashSet<(GroupId, &EncodedKey)> = FxHashSet::default();
		claimed.reserve(resolved.len());
		for slot in resolved {
			if !claimed.insert((slot.group, &slot.key)) {
				return internal_err!(
					"two windows of one batch resolve to one accumulator slot (group={:?})",
					slot.group
				);
			}
			keys.push(WindowStateKey::new(self.family, slot.group, slot.key.clone()));
		}
		let plan = fold.widen(
			self,
			Claimed {
				windows,
				resolved,
				keys: &mut keys,
			},
		)?;
		let batch_time = store.batch_time();
		let housed = !keys.is_empty();
		if housed {
			self.home.open(store, &keys)?;
		}
		let Folded {
			pending,
			held,
			dropped,
		} = fold.fold(
			self,
			plan,
			FoldBatch {
				store: &mut *store,
				windows,
				resolved,
				batch_time,
			},
		)?;

		let unnumbered: Vec<usize> = pending
			.iter()
			.zip(&held)
			.enumerate()
			.filter(|(_, (emit, (_, window)))| !emit.withdraw && window.row.is_none())
			.map(|(index, _)| index)
			.collect();
		let mut assigned: FxHashMap<usize, (RowNumber, bool)> = FxHashMap::default();
		assigned.reserve(unnumbered.len());
		if !unnumbered.is_empty() {
			let groups: Vec<GroupId> = unnumbered.iter().map(|&index| pending[index].group_id).collect();
			let surviving = store.get_row_numbers_for_groups(&groups)?;
			reifydb_assertions! {
				let requested = groups.len();
				let returned = surviving.len();
				assert!(
					returned == requested,
					"the identity lookup must answer every unnumbered window; a short answer leaves a \
					 publishing window without a row (requested={requested}, returned={returned})"
				);
			}
			let fresh = surviving.iter().filter(|row| row.is_none()).count();
			let mut next = match fresh {
				0 => 0,
				count => store.mint_row_numbers(count)?.0,
			};
			for (&index, row) in unnumbered.iter().zip(surviving) {
				let numbered = match row {
					Some(row) => (row, false),
					None => {
						let row = RowNumber(next);
						next += 1;
						(row, true)
					}
				};
				assigned.insert(index, numbered);
			}
		}

		let mut results: Vec<WindowResult<G, S, F::Output>> = Vec::with_capacity(pending.len());
		let mut withdrawn: Vec<GroupId> = Vec::new();
		for (index, (emit, (slot, mut window))) in pending.into_iter().zip(held).enumerate() {
			let (row_number, kind) = if emit.withdraw {
				let Some(row_number) = window.row else {
					return internal_err!(
						"a window holding a prior output must already own its row; withdrawing \
						 without one names a row no sink can find (group={:?})",
						emit.group_id
					);
				};
				withdrawn.push(emit.group_id);
				window.row = None;
				(row_number, EmitKind::Remove)
			} else {
				match (window.row, assigned.remove(&index)) {
					(Some(row_number), _) => (row_number, EmitKind::Update),
					(None, Some((row_number, true))) => (row_number, EmitKind::Insert),
					(None, Some((row_number, false))) => (row_number, EmitKind::Update),
					(None, None) => {
						return internal_err!(
							"a publishing window was left without a row (group={:?})",
							emit.group_id
						);
					}
				}
			};
			if !emit.withdraw {
				if window.row.is_none() {
					window.first_time = emit.span.start.as_time().unwrap_or(batch_time);
				}
				window.row = Some(row_number);
			}
			let first_time = window.first_time;
			self.home.put(slot, window)?;
			results.push(WindowResult {
				row_number,
				group: emit.group,
				span: emit.span,
				value: emit.value,
				prior: emit.prior,
				kind,
				first_time: Some(first_time),
			});
		}
		for slot in dropped {
			self.home.remove(slot)?;
		}
		if housed {
			self.home.close(store)?;
		}
		if !withdrawn.is_empty() {
			store.remove_row_number_for_group(&withdrawn)?;
		}
		Ok(results)
	}
}
