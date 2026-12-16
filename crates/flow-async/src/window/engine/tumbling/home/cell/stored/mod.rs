// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_macro::operator_state;

use crate::{
	operator::state::seal::coord::Coord,
	window::{
		accumulator::{CountedAccumulator, TailShare},
		engine::tumbling::home::cell::{Cell, Section},
	},
};

#[operator_state]
#[derive(Debug, Clone)]
pub struct StoredCell<A, X = (), H = ()> {
	borrowed: Vec<bool>,
	cell: Cell<A, X, H>,
}

impl<A, X, H> Cell<A, X, H> {
	pub fn into_stored<C: Coord>(mut self) -> StoredCell<A, X, H>
	where
		A: TailShare<C>,
	{
		let mut borrowed = vec![false; self.sections.len()];
		if let Some((donor, others)) = split_donor(&mut self.sections) {
			for (at, section) in others {
				if section.slot.acc.tail_fits(donor, C::from_order(section.start)) {
					section.slot.acc.clear_tail();
					borrowed[at] = true;
				}
			}
		}
		StoredCell {
			borrowed,
			cell: self,
		}
	}
}

impl<A, X, H> StoredCell<A, X, H> {
	pub fn into_cell<C: Coord>(self) -> Cell<A, X, H>
	where
		A: TailShare<C>,
	{
		let Self {
			borrowed,
			mut cell,
		} = self;
		if let Some((donor, others)) = split_donor(&mut cell.sections) {
			for (at, section) in others {
				if borrowed[at] {
					section.slot.acc.borrow_tail(donor, C::from_order(section.start));
				}
			}
		}
		cell
	}
}

type Others<'a, A, X> = Vec<(usize, &'a mut Section<A, X>)>;

fn split_donor<A, X>(sections: &mut [Section<A, X>]) -> Option<(&CountedAccumulator<A>, Others<'_, A, X>)> {
	let (at, _) = sections.iter().enumerate().min_by_key(|(_, section)| section.start)?;
	let mut others: Others<'_, A, X> = sections.iter_mut().enumerate().collect();
	let (_, donor) = others.remove(at);
	Some((&donor.slot.acc, others))
}
