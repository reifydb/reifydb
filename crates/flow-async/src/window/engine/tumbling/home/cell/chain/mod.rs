// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::take;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{interface::catalog::flow::OperatorId, internal_err};
use reifydb_value::{error::ValueError, util::hash::Hash128};

use crate::window::{
	accumulator::WindowAccumulator,
	engine::tumbling::{
		WindowSlot,
		home::cell::{Cells, Section, cell_key},
		stage::{Stage, carry::chain::Chain},
	},
};

impl<A: WindowAccumulator, St: Stage> Cells<A, St> {
	fn pair(&self, pair: Hash128, slot: &EncodedKey) -> Result<(OperatorId, usize), ValueError> {
		let member = self.seated()?;
		match self.index.get(&cell_key(self.family, pair, slot)) {
			Some(held) => Ok((member, *held)),
			None => internal_err!(
				"member {} asked for the carry chain of pair {pair:?}, whose cell was never preloaded",
				member.0
			),
		}
	}

	fn settle(&mut self, held: usize) {
		let sealed_below = &self.sealed_below;
		let held = &mut self.held[held];
		if held.settled {
			return;
		}
		held.settled = true;
		let sealed = |section: &Section<A, St::Extra>| {
			sealed_below.get(&section.member).is_some_and(|below| section.start < *below)
		};
		if held.cell.sections.is_empty() {
			St::trim(&mut held.cell.headers, sealed_below);
			return;
		}
		if held.cell.sections.iter().all(sealed) {
			held.cell.headers = St::Headers::default();
			held.cell.sections.clear();
			held.dirty = true;
			return;
		}
		for section in take(&mut held.cell.sections) {
			if sealed(&section) {
				St::fold_sealed(
					&mut held.cell.headers,
					section.member,
					section.start,
					&section.slot.extra,
				);
				held.dirty = true;
			} else {
				held.cell.sections.push(section);
			}
		}
		St::trim(&mut held.cell.headers, sealed_below);
	}

	pub(crate) fn chain(
		&mut self,
		pair: Hash128,
		slot: &EncodedKey,
	) -> Result<(usize, Chain<St::Carry>), ValueError> {
		let (member, held) = self.pair(pair, slot)?;
		self.settle(held);
		let cell = &self.held[held].cell;
		let mut chain = St::chain_of(&cell.headers, member);
		if let Some(section) = cell.sections.iter().find(|section| section.member == member)
			&& let Err(at) = chain.starts.binary_search(&section.start)
		{
			chain.starts.insert(at, section.start);
		}
		Ok((held, chain))
	}

	pub(crate) fn set_chain(&mut self, at: usize, chain: Chain<St::Carry>) -> Result<(), ValueError> {
		let member = self.seated()?;
		let section = self.newest.get(&at).copied();
		let Some(held) = self.held.get_mut(at) else {
			return internal_err!(
				"member {} wrote the carry chain of cell {at}, which is not held",
				member.0
			);
		};
		let section = section.or_else(|| {
			held.cell.sections.iter().find(|section| section.member == member).map(|section| section.start)
		});
		St::put_chain(&mut held.cell.headers, member, chain, section);
		held.dirty = true;
		Ok(())
	}

	pub(crate) fn held(&self, at: usize, start: u64) -> Result<Option<WindowSlot<A, St::Extra>>, ValueError> {
		let member = self.seated()?;
		let Some(held) = self.held.get(at) else {
			return internal_err!(
				"member {} read the carry chain of cell {at}, which is not held",
				member.0
			);
		};
		Ok(held.cell
			.sections
			.iter()
			.find(|section| section.member == member && section.start == start)
			.map(|section| section.slot.clone()))
	}
}
