// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, collections::BinaryHeap, mem, vec::IntoIter};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_model::{internal_error, sort::SortKey};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::vm::volcano::{
	query::{Next, QueryContext, QueryNode, WaitId, charge_query_memory_bytes},
	sort::OrderKeys,
};

struct Ranked {
	key: EncodedKey,
	arrival: usize,
	size: usize,
	row: Row,
}

impl PartialEq for Ranked {
	fn eq(&self, other: &Self) -> bool {
		self.cmp(other) == Ordering::Equal
	}
}

impl Eq for Ranked {}

impl PartialOrd for Ranked {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for Ranked {
	fn cmp(&self, other: &Self) -> Ordering {
		(&self.key, self.arrival).cmp(&(&other.key, other.arrival))
	}
}

pub(crate) struct TopKNode {
	input: Box<dyn QueryNode>,
	keys: Option<OrderKeys>,
	unbound: Option<ValueError>,
	limit: usize,
	ranked: BinaryHeap<Ranked>,
	charged: usize,
	total: usize,
	arrival: usize,
	best: Option<IntoIter<Ranked>>,
}

impl TopKNode {
	pub(crate) fn new(input: Box<dyn QueryNode>, by: Vec<SortKey>, limit: usize) -> Result<Self, ValueError> {
		let (keys, unbound) = match OrderKeys::bind(input.layout(), &by) {
			Ok(keys) => (Some(keys), None),
			Err(error) => (None, Some(error)),
		};
		Ok(Self {
			input,
			keys,
			unbound,
			limit,
			ranked: BinaryHeap::with_capacity(limit),
			charged: 0,
			total: 0,
			arrival: 0,
			best: None,
		})
	}

	#[instrument(level = "trace", skip_all, name = "volcano::top_k::collect")]
	fn collect_best<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Result<Vec<Ranked>, WaitId>, ValueError> {
		if self.limit == 0 {
			if let Next::Pending(wait) = self.input.next(rx, ctx)? {
				return Ok(Err(wait));
			}
			return Ok(Ok(Vec::new()));
		}
		loop {
			let row = match self.input.next(rx, ctx)? {
				Next::Row(row) => row,
				Next::Done => break,
				Next::Pending(wait) => return Ok(Err(wait)),
			};
			if self.unbound.is_some() {
				continue;
			}
			let keys = self
				.keys
				.as_mut()
				.ok_or_else(|| internal_error!("top-k pulled again after its bind error"))?;
			keys.load_ranks(&ctx.services, rx)?;
			let size = row.charge_size();
			let entry = Ranked {
				key: keys.encode(&row)?,
				arrival: self.arrival,
				size,
				row,
			};
			self.arrival += 1;
			if self.ranked.len() < self.limit {
				self.total += size;
				self.ranked.push(entry);
			} else if let Some(mut worst) = self.ranked.peek_mut()
				&& entry < *worst
			{
				self.total = self.total - worst.size + size;
				*worst = entry;
			} else {
				continue;
			}
			charge_query_memory_bytes(&ctx.memory, &mut self.charged, self.total)?;
		}
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		Ok(Ok(mem::take(&mut self.ranked).into_sorted_vec()))
	}
}

impl TopKNode {
	fn fill_best<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		context: &mut QueryContext,
	) -> Result<Option<WaitId>, ValueError> {
		let best = match self.collect_best(rx, context)? {
			Ok(best) => best,
			Err(wait) => return Ok(Some(wait)),
		};
		let best = best.into_iter();
		self.best.replace(best);
		Ok(None)
	}

	fn take_row(&mut self) -> Option<Row> {
		self.best.as_mut().and_then(Iterator::next).map(|ranked| ranked.row)
	}
}

impl QueryNode for TopKNode {
	fn layout(&self) -> &RowLayout {
		self.input.layout()
	}

	#[instrument(level = "trace", skip_all, name = "volcano::top_k::next")]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if self.best.is_none()
			&& let Some(wait) = self.fill_best(rx, ctx)?
		{
			return Ok(Next::Pending(wait));
		}
		let row = self.take_row();
		Ok(row.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("TopKNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
	}
}
