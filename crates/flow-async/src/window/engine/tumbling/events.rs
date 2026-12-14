// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	fmt::Debug,
	hash::Hash,
};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::operator::state::{OperatorState, StateCodec},
};
use reifydb_core::{internal_err, key::operator::state::group::GroupId, state::timer::StateStore};
use reifydb_value::{error::ValueError, reifydb_assertions, value::row_number::RowNumber};

use crate::{
	operator::state_access::batch,
	window::{
		accumulator::{CountedAccumulator, WindowAccumulator},
		engine::{
			EmitKind, WindowResult, WindowStateKey,
			tumbling::{
				PendingEmit, ResolvedSlot, SlotResolved, TumblingBuckets, TumblingEngine,
				TumblingIndexEntry, WindowSlot,
			},
		},
		span::{WindowAnchor, WindowSpan},
	},
};

impl<G, S, Accumulator> TumblingEngine<G, S, Accumulator>
where
	G: Clone + Eq + Ord + Hash + Debug,
	S: WindowAnchor + Hash,
	Accumulator: WindowAccumulator,
	G: StateCodec,
	TumblingIndexEntry<G, S>: OperatorState,
{
	pub(crate) fn resolve_slots<K>(order: &[(G, WindowSpan<S>)], slot_key: &K) -> SlotResolved<G, S>
	where
		K: Fn(&G, S) -> (GroupId, EncodedKey),
	{
		let mut resolved: SlotResolved<G, S> = HashMap::with_capacity(order.len());
		for (group, span) in order {
			let (id, key) = slot_key(group, span.start);
			resolved.insert(
				(group.clone(), *span),
				ResolvedSlot {
					group: id,
					key,
				},
			);
		}
		resolved
	}

	pub(crate) fn apply_events<NA>(
		&mut self,
		store: &mut dyn StateStore,
		mut buckets: TumblingBuckets<G, S, Accumulator::Contributions>,
		order: &[(G, WindowSpan<S>)],
		slot_resolved: &SlotResolved<G, S>,
		new_accumulator: &NA,
	) -> Result<Vec<WindowResult<G, S, Accumulator::Output>>, ValueError>
	where
		NA: Fn() -> Accumulator,
	{
		let mut pending: Vec<PendingEmit<G, S, Accumulator::Output>> = Vec::new();

		let mut keys: Vec<WindowStateKey> = Vec::new();
		let mut slots: HashMap<(G, WindowSpan<S>), usize> = HashMap::new();
		let mut claimed: HashSet<WindowStateKey> = HashSet::new();
		for ordered in order {
			if !buckets.contains_key(ordered) {
				continue;
			}
			let Some(resolved) = slot_resolved.get(ordered) else {
				continue;
			};
			let state_key = WindowStateKey::new(self.family, resolved.group, resolved.key.clone());
			if !claimed.insert(state_key.clone()) {
				return internal_err!(
					"two windows of one batch resolve to one accumulator slot (group={:?})",
					resolved.group
				);
			}
			slots.insert(ordered.clone(), keys.len());
			keys.push(state_key);
		}
		let batch_time = store.batch_time();
		let mut session = match keys.is_empty() {
			true => None,
			false => Some(batch::<_, WindowSlot<Accumulator>>(store, &keys)?),
		};
		let mut held: Vec<(usize, WindowSlot<Accumulator>)> = Vec::new();

		for ordered in order {
			let Some(events) = buckets.remove(ordered) else {
				continue;
			};
			let (group, span) = ordered.clone();

			let Some(ResolvedSlot {
				group: id,
				..
			}) = slot_resolved.get(&(group.clone(), span)).cloned()
			else {
				continue;
			};
			let (Some(session), Some(&slot)) = (session.as_mut(), slots.get(&(group.clone(), span))) else {
				continue;
			};

			let mut window = match session.value(slot)? {
				Some(window) => window,
				None => {
					self.opened.push((group.clone(), span));
					WindowSlot {
						row: None,
						first_time: span.start.as_time().unwrap_or(batch_time),
						acc: CountedAccumulator::new(new_accumulator()),
					}
				}
			};
			let was_empty_before = window.acc.is_empty();
			let prior = if was_empty_before {
				None
			} else {
				window.acc.finalize()
			};

			self.dropped_retractions += window.acc.apply(&events).dropped;

			let value = window.acc.finalize();

			match value {
				Some(value) => {
					pending.push(PendingEmit {
						group_id: id,
						group,
						span,
						value,
						prior,
						withdraw: false,
					});
					held.push((slot, window));
				}
				None => match prior.clone() {
					Some(p) => {
						pending.push(PendingEmit {
							group_id: id,
							group,
							span,
							value: p,
							prior,
							withdraw: true,
						});
						held.push((slot, window));
					}
					None => {
						session.set(slot, &window)?;
					}
				},
			}
		}
		reifydb_assertions! {
			assert!(
				buckets.is_empty(),
				"the resolution order must drain every bucket; a leftover bucket's events were \
				 silently dropped and its window never gets a row number (leftovers={})",
				buckets.len()
			);
		}

		let unnumbered: Vec<usize> = pending
			.iter()
			.zip(&held)
			.enumerate()
			.filter(|(_, (emit, (_, window)))| !emit.withdraw && window.row.is_none())
			.map(|(index, _)| index)
			.collect();
		let mut assigned: HashMap<usize, (RowNumber, bool)> = HashMap::with_capacity(unnumbered.len());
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

		let mut results: Vec<WindowResult<G, S, Accumulator::Output>> = Vec::with_capacity(pending.len());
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
			if let Some(session) = session.as_mut() {
				session.set(slot, &window)?;
			}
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
		if let Some(session) = session {
			session.commit(store)?;
		}
		if !withdrawn.is_empty() {
			store.remove_row_number_for_group(&withdrawn)?;
		}
		Ok(results)
	}
}
