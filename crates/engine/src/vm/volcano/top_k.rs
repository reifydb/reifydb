// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, collections::BinaryHeap, vec::IntoIter};

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{layout::RowLayout, view::Row},
};
use reifydb_core::{internal_error, sort::SortKey};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;
use tracing::instrument;

use crate::vm::volcano::{
	query::{QueryContext, QueryNode, charge_query_memory_bytes},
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
			best: None,
		})
	}

	#[instrument(level = "trace", skip_all, name = "volcano::top_k::collect")]
	fn collect_best<'a>(
		&mut self,
		rx: &mut Transaction<'a>,
		ctx: &mut QueryContext,
	) -> Result<Vec<Ranked>, ValueError> {
		if self.limit == 0 {
			self.input.next(rx, ctx)?;
			return Ok(Vec::new());
		}
		let mut best: BinaryHeap<Ranked> = BinaryHeap::with_capacity(self.limit);
		let mut charged = 0usize;
		let mut total = 0usize;
		let mut arrival = 0usize;
		while let Some(row) = self.input.next(rx, ctx)? {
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
				arrival,
				size,
				row,
			};
			arrival += 1;
			if best.len() < self.limit {
				total += size;
				best.push(entry);
			} else if let Some(mut worst) = best.peek_mut()
				&& entry < *worst
			{
				total = total - worst.size + size;
				*worst = entry;
			} else {
				continue;
			}
			charge_query_memory_bytes(&ctx.memory, &mut charged, total)?;
		}
		if let Some(error) = self.unbound.take() {
			return Err(error);
		}
		Ok(best.into_sorted_vec())
	}
}

impl TopKNode {
	fn fill_best<'a>(&mut self, rx: &mut Transaction<'a>, context: &mut QueryContext) -> Result<(), ValueError> {
		let best = self.collect_best(rx, context)?;
		let best = best.into_iter();
		self.best.replace(best);
		Ok(())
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
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		if self.best.is_none() {
			self.fill_best(rx, ctx)?;
		}
		let row = self.take_row();
		Ok(row)
	}

	fn describe(&self) -> (&'static str, String) {
		("TopKNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.input.as_ref()]
	}
}
