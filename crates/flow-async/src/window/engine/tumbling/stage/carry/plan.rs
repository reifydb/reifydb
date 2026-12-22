// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_value::util::hash::Hash128;

use crate::{operator::state::seal::coord::Coord, window::engine::tumbling::stage::carry::chain::Chain};

pub struct PairPlan<S: Coord, C> {
	pub(crate) pair: Hash128,
	pub(crate) key: EncodedKey,
	pub(crate) size: S::Span,
	pub(crate) chain: Chain<C>,
	pub(crate) slots: Vec<(u64, usize)>,
	pub(crate) before: Option<(u64, Option<C>)>,
	pub(crate) held: usize,
	pub(crate) earliest: Option<u64>,
	pub(crate) added: Vec<u64>,
}

pub(crate) fn slot_at(slots: &[(u64, usize)], start: u64) -> Option<usize> {
	slots.binary_search_by_key(&start, |(known, _)| *known).ok().map(|at| slots[at].1)
}

pub(crate) fn put_slot(slots: &mut Vec<(u64, usize)>, start: u64, slot: usize) {
	match slots.binary_search_by_key(&start, |(known, _)| *known) {
		Ok(at) => slots[at].1 = slot,
		Err(at) => slots.insert(at, (start, slot)),
	}
}

pub struct CarryPlan<G, S: Coord, C> {
	pub(crate) pairs: BTreeMap<G, PairPlan<S, C>>,
	pub(crate) claims: Vec<Option<(usize, u64)>>,
}
