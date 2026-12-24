// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_macro::operator_state;
use reifydb_model::metrics::heap::HeapSize;
use reifydb_value::{error::ValueError, reifydb_assertions};

use crate::window::accumulator::{MergeAccumulator, WindowAccumulator};

const STEPS_PER_OPERATION: usize = 2;

pub trait DabaPanes<A> {
	fn value(&mut self, merge: Merge<A>, pane: u64) -> Result<A, ValueError>;

	fn partial(&mut self, pane: u64) -> Result<A, ValueError>;

	fn set_partial(&mut self, merge: Merge<A>, pane: u64, partial: A) -> Result<(), ValueError>;

	fn last_below(&mut self, from: u64, below: u64) -> Result<Option<u64>, ValueError>;
}

#[operator_state]
#[derive(Clone, Debug, PartialEq)]
pub struct DabaQueue<A> {
	front_len: u64,
	back_len: u64,
	l: u64,
	r: u64,
	a: u64,
	b: u64,
	end: u64,
	mid: Option<A>,
	back: Option<A>,
}

impl<A> Default for DabaQueue<A> {
	fn default() -> Self {
		Self {
			front_len: 0,
			back_len: 0,
			l: 0,
			r: 0,
			a: 0,
			b: 0,
			end: 0,
			mid: None,
			back: None,
		}
	}
}

impl<A: HeapSize> HeapSize for DabaQueue<A> {
	fn heap_size(&self) -> usize {
		self.mid.heap_size() + self.back.heap_size()
	}
}

pub struct Merge<A> {
	pub merge: fn(&mut A, &A),
	pub compact: fn(&mut A),
}

impl<A> Clone for Merge<A> {
	fn clone(&self) -> Self {
		*self
	}
}

impl<A> Copy for Merge<A> {}

impl<A: MergeAccumulator> Merge<A> {
	pub fn of() -> Self {
		Self {
			merge: <A as MergeAccumulator>::merge,
			compact: <A as MergeAccumulator>::compact,
		}
	}
}

impl<A: WindowAccumulator> Merge<A> {
	pub fn merged(&self, older: Option<A>, newer: &A) -> A {
		match older {
			Some(mut older) => {
				(self.merge)(&mut older, newer);
				older
			}
			_ => newer.clone(),
		}
	}
}

impl<A: WindowAccumulator> DabaQueue<A> {
	pub fn len(&self) -> u64 {
		self.front_len + self.back_len
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}

	pub fn end(&self) -> u64 {
		self.end
	}

	pub fn push(
		&mut self,
		merge: Merge<A>,
		panes: &mut dyn DabaPanes<A>,
		pane: u64,
		value: &A,
	) -> Result<(), ValueError> {
		reifydb_assertions! {
			assert!(
				self.is_empty() || pane >= self.end,
				"a pane pushed at {pane} sits below the queue end {}; the queue would fold it out of order",
				self.end
			);
		}
		self.back = Some(merge.merged(self.back.take(), value));
		self.back_len += 1;
		self.end = pane + 1;
		self.fixup(merge, panes)
	}

	pub fn pop(&mut self, merge: Merge<A>, panes: &mut dyn DabaPanes<A>) -> Result<(), ValueError> {
		reifydb_assertions! {
			assert!(self.front_len > 0, "a pop from a queue whose front is empty");
		}
		self.front_len -= 1;
		self.fixup(merge, panes)
	}

	pub fn query(
		&self,
		merge: Merge<A>,
		panes: &mut dyn DabaPanes<A>,
		front: Option<u64>,
	) -> Result<Option<A>, ValueError> {
		if self.front_len == 0 {
			return Ok(self.back.clone());
		}
		let Some(front) = front else {
			return Ok(self.back.clone());
		};
		reifydb_assertions! {
			assert!(
				self.mid.is_none() || front < self.r || front >= self.a,
				"the queue front {front} sits in the mid range [{}, {}) that is not converted yet",
				self.r,
				self.a
			);
		}
		let mut total = panes.partial(front)?;
		if front < self.l
			&& let Some(mid) = &self.mid
		{
			(merge.merge)(&mut total, mid);
		}
		Ok(Some(match &self.back {
			Some(back) => merge.merged(Some(total), back),
			None => total,
		}))
	}

	fn fixup(&mut self, merge: Merge<A>, panes: &mut dyn DabaPanes<A>) -> Result<(), ValueError> {
		if self.mid.is_none() && self.back_len > self.front_len {
			self.mid = self.back.take();
			self.l = self.b;
			self.r = self.b;
			self.a = self.end;
			self.b = self.end;
			self.front_len += self.back_len;
			self.back_len = 0;
		}
		for _ in 0..STEPS_PER_OPERATION {
			self.step(merge, panes)?;
		}
		Ok(())
	}

	fn step(&mut self, merge: Merge<A>, panes: &mut dyn DabaPanes<A>) -> Result<(), ValueError> {
		let Some(mid) = &self.mid else {
			return Ok(());
		};
		if self.a > self.r {
			match panes.last_below(self.r, self.a)? {
				None => self.a = self.r,
				Some(pane) => {
					let value = panes.value(merge, pane)?;
					let partial = if self.a < self.b {
						merge.merged(Some(value), &panes.partial(self.a)?)
					} else {
						value
					};
					panes.set_partial(merge, pane, partial)?;
					self.a = pane;
				}
			}
			return Ok(());
		}
		match panes.last_below(0, self.l)? {
			None => {
				self.l = self.b;
				self.r = self.b;
				self.a = self.b;
				self.mid = None;
			}
			Some(pane) => {
				let partial = merge.merged(Some(panes.partial(pane)?), mid);
				panes.set_partial(merge, pane, partial)?;
				self.l = pane;
			}
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests;
