// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet, hash_map::Entry},
	hash::Hash,
};

use reifydb_model::internal_err;
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::{
	operator::state::seal::coord::Coord,
	window::{
		accumulator::{AccumulatorEvents, AccumulatorOp, Contributions},
		driver::rows::{WindowColumns, WindowDiff, WindowRows},
		engine::tumbling::TumblingBuckets,
		span::WindowSpan,
	},
};

pub struct Routed<G, C, X> {
	pub buckets: TumblingBuckets<G, C, X>,
	pub arrival: Vec<(G, WindowSpan<C>)>,
	pub window_max_coord: HashMap<(G, WindowSpan<C>), C>,
}

pub(crate) struct Routing<G, C: Coord, X> {
	size: C::Span,
	slide: Option<C::Span>,
	index: HashMap<(G, WindowSpan<C>), usize>,
	windows: Vec<((G, WindowSpan<C>), AccumulatorEvents<X>, Option<C>)>,
}

impl<G, C, X> Routing<G, C, X>
where
	G: Clone + Ord + Hash,
	C: Coord + Hash,
	X: Contributions,
{
	fn push(
		&mut self,
		op: AccumulatorOp,
		group: &G,
		coord: Option<C>,
		contribution: &X::Item,
	) -> Result<(), ValueError> {
		let Some(coord) = coord else {
			return Ok(());
		};
		let Some(slide) = self.slide else {
			let Some(span) = WindowSpan::checked_for_coord(coord, self.size) else {
				return internal_err!(
					"a tumbling window of size {:?} holding {coord:?} would end past the coordinate maximum",
					self.size
				);
			};
			self.push_span(op, group, coord, span, contribution);
			return Ok(());
		};
		let Some(spans) = WindowSpan::covering(coord, self.size, slide) else {
			return internal_err!(
				"a sliding window of size {:?} holding {coord:?} would end past the coordinate maximum",
				self.size
			);
		};
		for span in spans {
			self.push_span(op, group, coord, span, contribution);
		}
		Ok(())
	}

	fn new(size: C::Span, slide: Option<C::Span>) -> Self {
		Self {
			size,
			slide,
			index: HashMap::new(),
			windows: Vec::new(),
		}
	}

	pub(crate) fn sessions(gap: C::Span) -> Self {
		Self::new(gap, None)
	}

	fn push_diff(&mut self, index: usize, diff: &WindowDiff<G, C, X::Item>) -> Result<(), ValueError> {
		match diff {
			WindowDiff::Insert(post) => self.push_all(AccumulatorOp::Add, post),
			WindowDiff::Remove(pre) => self.push_all(AccumulatorOp::Remove, pre),
			WindowDiff::Update {
				pre,
				post,
			} => self.push_update(index, pre, post),
			WindowDiff::Retract(_) => {
				internal_err!(
					"diff {index} is a session retract, which a tumbling or sliding window cannot route"
				)
			}
		}
	}

	pub(crate) fn push_span(
		&mut self,
		op: AccumulatorOp,
		group: &G,
		coord: C,
		span: WindowSpan<C>,
		contribution: &X::Item,
	) {
		let (_, events, latest) = self.window(group, span);
		if op == AccumulatorOp::Add {
			*latest = Some(latest.map_or(coord, |latest| latest.max(coord)));
		}
		events.push(op, contribution.clone());
	}

	pub(crate) fn retract_span(&mut self, group: &G, span: WindowSpan<C>, contribution: &X::Item) {
		let (_, events, _) = self.window(group, span);
		events.push(AccumulatorOp::Remove, contribution.clone());
	}

	fn window(
		&mut self,
		group: &G,
		span: WindowSpan<C>,
	) -> &mut ((G, WindowSpan<C>), AccumulatorEvents<X>, Option<C>) {
		let key = (group.clone(), span);
		let at = match self.index.entry(key.clone()) {
			Entry::Occupied(slot) => *slot.get(),
			Entry::Vacant(slot) => {
				self.windows.push((key, AccumulatorEvents::new(), None));
				*slot.insert(self.windows.len() - 1)
			}
		};
		&mut self.windows[at]
	}

	fn push_row(
		&mut self,
		op: AccumulatorOp,
		columns: &WindowColumns<G, C, X::Item>,
		row: usize,
	) -> Result<(), ValueError> {
		self.push(op, &columns.groups()[row], columns.coords()[row], &columns.contributions()[row])
	}

	fn push_all(&mut self, op: AccumulatorOp, columns: &WindowColumns<G, C, X::Item>) -> Result<(), ValueError> {
		for row in 0..columns.len() {
			self.push_row(op, columns, row)?;
		}
		Ok(())
	}

	fn push_update(
		&mut self,
		diff: usize,
		pre: &WindowColumns<G, C, X::Item>,
		post: &WindowColumns<G, C, X::Item>,
	) -> Result<(), ValueError> {
		let number = |columns: &WindowColumns<G, C, X::Item>, row: usize| -> Result<RowNumber, ValueError> {
			match columns.rows()[row] {
				Some(number) => Ok(number),
				None => internal_err!(
					"update diff {diff} has a row without a row number at batch index {}",
					columns.index()[row]
				),
			}
		};
		let mut seen: HashSet<RowNumber> = HashSet::new();
		let mut run_pre: Vec<usize> = Vec::new();
		let mut run_post: Vec<usize> = Vec::new();
		let (mut p, mut q) = (0, 0);
		while p < pre.len() || q < post.len() {
			let index = match (pre.index().get(p), post.index().get(q)) {
				(Some(&a), Some(&b)) => a.min(b),
				(Some(&a), None) => a,
				(None, Some(&b)) => b,
				(None, None) => break,
			};
			let before = (pre.index().get(p) == Some(&index)).then_some(p);
			let after = (post.index().get(q) == Some(&index)).then_some(q);
			let mut numbers = Vec::with_capacity(2);
			if let Some(row) = before {
				numbers.push(number(pre, row)?);
			}
			if let Some(row) = after {
				numbers.push(number(post, row)?);
			}
			if numbers.iter().any(|n| seen.contains(n)) {
				self.flush_run(pre, post, &mut run_pre, &mut run_post)?;
				seen.clear();
			}
			seen.extend(numbers);
			if let Some(row) = before {
				run_pre.push(row);
				p += 1;
			}
			if let Some(row) = after {
				run_post.push(row);
				q += 1;
			}
		}
		self.flush_run(pre, post, &mut run_pre, &mut run_post)
	}

	fn flush_run(
		&mut self,
		pre: &WindowColumns<G, C, X::Item>,
		post: &WindowColumns<G, C, X::Item>,
		run_pre: &mut Vec<usize>,
		run_post: &mut Vec<usize>,
	) -> Result<(), ValueError> {
		for row in run_pre.drain(..) {
			self.push_row(AccumulatorOp::Remove, pre, row)?;
		}
		for row in run_post.drain(..) {
			self.push_row(AccumulatorOp::Add, post, row)?;
		}
		Ok(())
	}

	pub(crate) fn finish(self) -> Routed<G, C, X> {
		let mut routed = Routed {
			buckets: TumblingBuckets::new(),
			arrival: Vec::with_capacity(self.windows.len()),
			window_max_coord: HashMap::with_capacity(self.windows.len()),
		};
		for (key, events, latest) in self.windows {
			routed.arrival.push(key.clone());
			if let Some(latest) = latest {
				routed.window_max_coord.insert(key.clone(), latest);
			}
			routed.buckets.insert(key, events);
		}
		routed
	}
}

pub fn route_tumbling<R, X>(
	rows: &mut R,
	size: <R::Coord as Coord>::Span,
) -> Result<Routed<R::Group, R::Coord, X>, ValueError>
where
	R: WindowRows,
	X: Contributions<Item = R::Contribution>,
	R::Group: Clone + Ord + Hash,
	R::Coord: Coord + Hash,
{
	route(rows, size, None)
}

pub fn route_sliding<R, X>(
	rows: &mut R,
	size: <R::Coord as Coord>::Span,
	slide: <R::Coord as Coord>::Span,
) -> Result<Routed<R::Group, R::Coord, X>, ValueError>
where
	R: WindowRows,
	X: Contributions<Item = R::Contribution>,
	R::Group: Clone + Ord + Hash,
	R::Coord: Coord + Hash,
{
	route(rows, size, Some(slide))
}

fn route<R, X>(
	rows: &mut R,
	size: <R::Coord as Coord>::Span,
	slide: Option<<R::Coord as Coord>::Span>,
) -> Result<Routed<R::Group, R::Coord, X>, ValueError>
where
	R: WindowRows,
	X: Contributions<Item = R::Contribution>,
	R::Group: Clone + Ord + Hash,
	R::Coord: Coord + Hash,
{
	let mut routing = Routing::new(size, slide);
	for diff in 0..rows.diff_count() {
		routing.push_diff(diff, &rows.diff(diff)?)?;
	}
	Ok(routing.finish())
}

pub fn route_extracted<G, C, X>(
	diffs: &[WindowDiff<G, C, X::Item>],
	size: C::Span,
	slide: Option<C::Span>,
) -> Result<Routed<G, C, X>, ValueError>
where
	G: Clone + Ord + Hash,
	C: Coord + Hash,
	X: Contributions,
{
	let mut routing = Routing::new(size, slide);
	for (index, diff) in diffs.iter().enumerate() {
		routing.push_diff(index, diff)?;
	}
	Ok(routing.finish())
}
