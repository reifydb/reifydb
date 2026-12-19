// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::{Row, RowSlot},
};
use reifydb_core::internal_error;
use reifydb_rql_evaluate::tree::row::overlay_row;
use reifydb_rql_compiler::nodes::ImageHalf;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, system_columns::SystemColumn, value_type::field::FieldType},
};

use crate::vm::volcano::query::{Drain, Next, QueryContext, QueryNode, pull};

pub struct ReturningRows {
	pub post: ImageRowsHalf,
	pub pre: ImageRowsHalf,
}

pub struct ImageRowsHalf {
	pub layout: Arc<RowLayout>,
	pub rows: Arc<Vec<Row>>,
}

pub(crate) struct ReturningScanNode {
	layout: Arc<RowLayout>,
	rows: Arc<Vec<Row>>,
	next: usize,
}

impl ReturningScanNode {
	pub(crate) fn new(half: ImageHalf, context: &QueryContext) -> Result<Self, ValueError> {
		let returning = context
			.returning
			.as_ref()
			.ok_or_else(|| internal_error!("a RETURNING image was compiled with no written rows"))?;
		let half = match half {
			ImageHalf::Post => &returning.post,
			ImageHalf::Pre => &returning.pre,
		};
		Ok(Self {
			layout: half.layout.clone(),
			rows: half.rows.clone(),
			next: 0,
		})
	}
}

impl QueryNode for ReturningScanNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		let row = self.rows.get(self.next).cloned();
		self.next += row.is_some() as usize;
		Ok(row.into())
	}

	fn describe(&self) -> (&'static str, String) {
		("ReturningScanNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}

pub(crate) struct ReturningNode {
	post: Box<dyn QueryNode>,
	pre: Box<dyn QueryNode>,
	layout: RowLayout,
	post_row_number: Option<RowSlot>,
	pre_row_number: Option<RowSlot>,
	kept: Vec<LayoutColumn>,
	drain: Drain,
	pres: Option<HashMap<u64, Row>>,
}

impl ReturningNode {
	pub(crate) fn new(post: Box<dyn QueryNode>, pre: Box<dyn QueryNode>) -> Result<Self, ValueError> {
		let post_row_number = row_number_slot(post.layout());
		let pre_row_number = row_number_slot(pre.layout());
		let taken = |name: &str| post.layout().columns().iter().any(|column| column.name == name);
		let kept: Vec<LayoutColumn> = pre
			.layout()
			.user_columns()
			.filter(|column| !taken(&format!("pre_{}", column.name)))
			.cloned()
			.collect();
		let columns = post
			.layout()
			.columns()
			.iter()
			.map(|column| (column.name.clone(), column.field_type.clone()))
			.chain(kept.iter().map(|column| {
				let field_type = FieldType {
					optional: true,
					..column.field_type.clone()
				};
				(format!("pre_{}", column.name), field_type)
			}));
		Ok(Self {
			layout: RowLayout::overlay(columns)?,
			post,
			pre,
			post_row_number,
			pre_row_number,
			kept,
			drain: Drain::default(),
			pres: None,
		})
	}

	fn pair(&self, post: &Row, pres: &HashMap<u64, Row>) -> Result<Row, ValueError> {
		let pre = match pres.is_empty() {
			true => None,
			false => {
				let row_number =
					self.post_row_number.and_then(|slot| post.u64(slot)).ok_or_else(|| {
						internal_error!("a RETURNING row holds no {}", SystemColumn::RowNumbers)
					})?;
				pres.get(&row_number)
			}
		};
		let values =
			self.post.layout().values(post).into_iter().chain(self.kept.iter().map(|column| match pre {
				Some(pre) => pre.value(column.slot),
				None => Value::none_of(column.field_type.value_type.clone()),
			}));
		Ok(overlay_row(values))
	}
}

fn row_number_slot(layout: &RowLayout) -> Option<RowSlot> {
	layout.columns().iter().find(|column| column.name == SystemColumn::RowNumbers.name()).map(|column| column.slot)
}

impl QueryNode for ReturningNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	fn next<'a>(&mut self, rx: &mut Transaction<'a>, ctx: &mut QueryContext) -> Result<Next, ValueError> {
		if self.pres.is_none() {
			if let Some(wait) = self.drain.fill(&mut self.pre, rx, ctx)? {
				return Ok(Next::Pending(wait));
			}
			let mut pres = HashMap::new();
			for row in self.drain.take() {
				let row_number =
					self.pre_row_number.and_then(|slot| row.u64(slot)).ok_or_else(|| {
						internal_error!(
							"a RETURNING pre row holds no {}",
							SystemColumn::RowNumbers
						)
					})?;
				pres.insert(row_number, row);
			}
			self.pres = Some(pres);
		}
		let Some(post) = pull!(self.post.next(rx, ctx)) else {
			return Ok(Next::Done);
		};
		let pres = self.pres.as_ref().ok_or_else(|| internal_error!("RETURNING pre rows were never read"))?;
		Ok(Next::Row(self.pair(&post, pres)?))
	}

	fn describe(&self) -> (&'static str, String) {
		("ReturningNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		vec![self.post.as_ref(), self.pre.as_ref()]
	}
}
