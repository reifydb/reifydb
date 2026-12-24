// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeSet, HashMap},
	slice::from_ref,
};

use reifydb_codec::row::{
	bytes::EncodedBytes,
	operator::state::{decode, encode},
	pod::EncodedPodRow,
};
use reifydb_model::{
	internal_err,
	key::{
		operator::{
			keyspace::root::{CustomUnmanaged, CustomUnmanagedSuffix, TakeRow, TakeRowKey},
			state::{GroupStateKey, group::GroupId},
		},
		typed::direction::Asc,
	},
	state::typed::typed_key,
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{datetime::DateTime, row_number::RowNumber},
};

use crate::{
	error::FlowAsyncError,
	operator::{
		host::HostContext,
		take::{Kind, Output, RowAge, TakePlan, TakeRows, TakeState, codec::is_timed},
	},
};

impl TakePlan {
	fn state_key() -> GroupStateKey {
		typed_key::<CustomUnmanaged>(
			GroupId::ROOT,
			&CustomUnmanagedSuffix {
				id: Asc([0u8; 16]),
			},
		)
	}

	fn row_key(row: RowNumber) -> GroupStateKey {
		typed_key::<TakeRow>(
			GroupId::ROOT,
			&TakeRowKey {
				row: Asc(row),
			},
		)
	}

	pub(crate) fn load_rows(
		&self,
		host: &mut dyn HostContext,
		outputs: &[Output],
	) -> Result<HashMap<RowNumber, EncodedBytes>, ValueError> {
		let wanted: BTreeSet<RowNumber> = outputs.iter().flat_map(Output::unread).collect();
		if wanted.is_empty() {
			return Ok(HashMap::new());
		}
		let keys: Vec<GroupStateKey> = wanted.iter().map(|row| Self::row_key(*row)).collect();
		let found = host.state_get(&keys)?;
		let mut loaded = HashMap::with_capacity(keys.len());
		for ((row, key), found) in wanted.into_iter().zip(&keys).zip(found) {
			let Some(found) = found else {
				return internal_err!("a take row its index names has no stored bytes");
			};
			host.state_classify(key, true);
			loaded.insert(row, found.into_bytes());
		}
		Ok(loaded)
	}

	pub(crate) fn store_rows(
		&self,
		host: &mut dyn HostContext,
		state: &TakeState,
		rows: TakeRows,
	) -> Result<(), ValueError> {
		let mut sets = Vec::new();
		for (row, encoded) in rows.fresh {
			if !state.holds(&row) {
				continue;
			}
			let key = Self::row_key(row);
			if !rows.stored.contains(&row) {
				host.state_classify(&key, false);
			}
			sets.push((key, EncodedPodRow::from(encoded)));
		}
		let removes: Vec<GroupStateKey> =
			rows.stored.iter().filter(|row| !state.holds(row)).map(|row| Self::row_key(*row)).collect();
		host.state_set(sets)?;
		host.state_remove(&removes)
	}

	pub(crate) fn load_take_state(&self, host: &mut dyn HostContext) -> Result<TakeState, ValueError> {
		let key = Self::state_key();
		let Some(row) = host.state_get(from_ref(&key))?.pop().flatten() else {
			return Ok(TakeState::default());
		};
		if row.is_empty() {
			return Ok(TakeState::default());
		}
		decode::<TakeState>(&row).map_err(|e| {
			ValueError::from(FlowAsyncError::Decode {
				state: "TakeState",
				cause: e.to_string(),
			})
		})
	}

	pub(crate) fn store_take_state(&self, host: &mut dyn HostContext, state: &TakeState) -> Result<(), ValueError> {
		let row = encode(state).map_err(|e| {
			ValueError::from(FlowAsyncError::Encode {
				state: "TakeState",
				cause: e.to_string(),
			})
		})?;
		host.state_set(vec![(Self::state_key(), row)])
	}

	#[inline]
	fn prune_candidates(&self, state: &mut TakeState, rows: &mut TakeRows) {
		let cap = self.limit.saturating_mul(4);
		while state.candidates_by_age.len() > cap {
			let Some((&oldest_age, &oldest_row)) = state.candidates_by_age.iter().next() else {
				break;
			};
			state.candidates_by_age.remove(&oldest_age);
			state.candidates_by_row.remove(&oldest_row);
			rows.fresh.remove(&oldest_row);
		}
	}

	#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
	pub(crate) fn assert_candidates_stay_older_than_live(&self, state: &TakeState) {
		reifydb_assertions! {
			if let (Some(newest_candidate), Some(oldest_live)) =
				(state.candidates_by_age.keys().next_back(), state.by_age.keys().next())
			{
				assert!(
					newest_candidate < oldest_live,
					"a demoted candidate is at least as new as the oldest live row, so the next removal \
					 promotes a row the subscriber should already hold and skips the one that should \
					 enter (candidate={:?}, live={:?})",
					newest_candidate,
					oldest_live
				);
			}
		}
	}

	#[inline]
	pub(crate) fn promote_one_candidate(&self, state: &mut TakeState, rows: &TakeRows, output: &mut Output) {
		let Some((&age, &row_number)) = state.candidates_by_age.iter().next_back() else {
			return;
		};
		let (count, timed) =
			state.candidates_by_row.get(&row_number).map(|(_, c, t)| (*c, *t)).unwrap_or((1, false));
		state.candidates_by_age.remove(&age);
		state.candidates_by_row.remove(&row_number);
		state.by_age.insert(age, row_number);
		state.by_row.insert(row_number, (age, count, timed));

		output.stored(Kind::Insert, row_number, timed, rows.fresh.get(&row_number).cloned());
	}

	pub(crate) fn admit_batch(
		&self,
		state: &mut TakeState,
		rows: &mut TakeRows,
		fresh: Vec<(RowNumber, usize, usize)>,
		times: &[Option<DateTime>],
		encoded: &[EncodedBytes],
		output: &mut Output,
	) -> Result<(), ValueError> {
		let mut fresh: Vec<(RowAge, usize, usize)> = fresh
			.into_iter()
			.map(|(row_number, row_idx, count)| {
				Ok((RowAge::of(times.get(row_idx).copied().flatten(), row_number)?, row_idx, count))
			})
			.collect::<Result<_, ValueError>>()?;
		fresh.sort_unstable_by(|a, b| b.0.cmp(&a.0));
		for (age, row_idx, count) in fresh {
			self.admit_new_row(state, rows, age, count, (row_idx, encoded[row_idx].clone()), output)?;
		}
		Ok(())
	}

	pub(crate) fn rerank_row(
		&self,
		state: &mut TakeState,
		rows: &mut TakeRows,
		age: RowAge,
		(row_idx, encoded): (usize, EncodedBytes),
		output: &mut Output,
	) -> Result<bool, ValueError> {
		let row_number = age.row;
		if let Some(&(held, count, _)) = state.by_row.get(&row_number) {
			if held == age {
				return Ok(false);
			}
			let timed = is_timed(&encoded)?;
			rows.fresh.insert(row_number, encoded);
			state.by_age.remove(&held);
			state.by_row.remove(&row_number);
			if state.candidates_by_age.keys().next_back().is_some_and(|newest| *newest > age) {
				state.candidates_by_age.insert(age, row_number);
				state.candidates_by_row.insert(row_number, (age, count, timed));
				output.input(Kind::Remove, row_number, row_idx);
				self.promote_one_candidate(state, rows, output);
				self.prune_candidates(state, rows);
			} else {
				state.by_age.insert(age, row_number);
				state.by_row.insert(row_number, (age, count, timed));
				output.input(Kind::Update, row_number, row_idx);
			}
			return Ok(true);
		}
		if let Some(&(candidate, count, _)) = state.candidates_by_row.get(&row_number) {
			if candidate == age {
				return Ok(false);
			}
			state.candidates_by_age.remove(&candidate);
			state.candidates_by_row.remove(&row_number);
			self.admit_new_row(state, rows, age, count, (row_idx, encoded), output)?;
			return Ok(true);
		}
		Ok(false)
	}

	#[inline]
	fn admit_new_row(
		&self,
		state: &mut TakeState,
		rows: &mut TakeRows,
		age: RowAge,
		count: usize,
		(row_idx, encoded): (usize, EncodedBytes),
		output: &mut Output,
	) -> Result<(), ValueError> {
		if self.limit == 0 {
			return Ok(());
		}

		let row_number = age.row;
		let timed = is_timed(&encoded)?;
		rows.fresh.insert(row_number, encoded);

		if state.by_age.len() >= self.limit
			&& state.by_age.keys().next().is_some_and(|oldest_live| age <= *oldest_live)
		{
			state.candidates_by_age.insert(age, row_number);
			state.candidates_by_row.insert(row_number, (age, count, timed));
			self.prune_candidates(state, rows);
			return Ok(());
		}

		state.by_age.insert(age, row_number);
		state.by_row.insert(row_number, (age, count, timed));
		output.input(Kind::Insert, row_number, row_idx);

		if state.by_age.len() > self.limit {
			let oldest = state.by_age.iter().next().map(|(a, r)| (*a, *r));
			if let Some((oldest_age, oldest_row)) = oldest {
				let (count, oldest_timed) =
					state.by_row.get(&oldest_row).map(|(_, c, t)| (*c, *t)).unwrap_or((1, false));
				state.by_age.remove(&oldest_age);
				state.by_row.remove(&oldest_row);
				state.candidates_by_age.insert(oldest_age, oldest_row);
				state.candidates_by_row.insert(oldest_row, (oldest_age, count, oldest_timed));
				output.stored(
					Kind::Remove,
					oldest_row,
					oldest_timed,
					rows.fresh.get(&oldest_row).cloned(),
				);
			}
		}

		self.prune_candidates(state, rows);
		Ok(())
	}
}
