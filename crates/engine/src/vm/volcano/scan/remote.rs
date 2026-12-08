// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_single_threaded))]
use std::collections::HashMap;
use std::collections::VecDeque;
#[cfg(not(reifydb_single_threaded))]
use std::sync::Arc;

use reifydb_codec::row::view::Row;
#[cfg(not(reifydb_single_threaded))]
use reifydb_core::internal_error;
#[cfg(not(reifydb_single_threaded))]
use reifydb_evaluate::stack::Variable;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::{params::Params, value::Value};
use tracing::instrument;
#[cfg(not(reifydb_single_threaded))]
use {reifydb_core::value::batch::scalar::is_scalar, reifydb_core::value::batch::scalar::scalar_value};

#[cfg(not(reifydb_single_threaded))]
use crate::vm::volcano::border::split_batch;
use crate::vm::volcano::{
	layout::RowLayout,
	query::{QueryContext, QueryNode},
};

pub(crate) struct RemoteFetchNode {
	layout: RowLayout,
	rows: VecDeque<Row>,
}

impl RemoteFetchNode {
	#[cfg_attr(reifydb_single_threaded, allow(unused_variables, unused_mut))]
	pub fn new(
		address: String,
		token: Option<String>,
		remote_rql: String,
		variable_names: Vec<String>,
		ctx: &QueryContext,
	) -> Result<Self, ValueError> {
		let mut node = Self {
			layout: RowLayout::empty(),
			rows: VecDeque::new(),
		};
		#[cfg(not(reifydb_single_threaded))]
		if let Some(ref registry) = ctx.services.remote_registry {
			let mut named_params: HashMap<String, Value> = HashMap::new();
			for var_name in &variable_names {
				if let Some(Variable::Columns {
					batch,
				}) = ctx.symbols.get(var_name) && is_scalar(batch)
				{
					named_params.insert(var_name.clone(), scalar_value(batch)?);
				}
			}

			let params = if named_params.is_empty() {
				ctx.params.clone()
			} else if let Params::Named(ref existing) = ctx.params {
				let mut merged = named_params;
				for (k, v) in existing.iter() {
					merged.insert(k.clone(), v.clone());
				}
				Params::Named(Arc::new(merged))
			} else {
				Params::Named(Arc::new(named_params))
			};

			let frames = registry.forward_query(&address, &remote_rql, params, token.as_deref())?;

			for (index, frame) in frames.into_iter().enumerate() {
				let (layout, rows) = split_batch(&frame.batch)?;
				match index {
					0 => node.layout = layout,
					_ if layout != node.layout => {
						return Err(internal_error!(
							"remote frame {} of {} differs in columns from the first frame",
							index,
							address
						));
					}
					_ => {}
				}
				node.rows.extend(rows);
			}
		}
		Ok(node)
	}
}

impl QueryNode for RemoteFetchNode {
	fn layout(&self) -> &RowLayout {
		&self.layout
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::remote::next")]
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		Ok(self.rows.pop_front())
	}
}
