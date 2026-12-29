// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_single_threaded))]
use std::collections::HashMap;
use std::collections::VecDeque;
#[cfg(not(reifydb_single_threaded))]
use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
#[cfg(not(reifydb_single_threaded))]
use reifydb_model::internal_error;
#[cfg(not(reifydb_single_threaded))]
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_syntax::print::map::SourceMap;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::{params::Params, value::Value};
use tracing::instrument;

#[cfg(not(reifydb_single_threaded))]
use crate::remote::position::remap;
use crate::vm::volcano::query::{Next, QueryContext, QueryNode};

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
		map: SourceMap,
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
				if let Some((value, _)) = ctx.symbols.get(var_name).and_then(Variable::as_scalar) {
					named_params.insert(var_name.clone(), value.clone());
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

			let result_sets = registry
				.forward_query(&address, &remote_rql, params, token.as_deref())
				.map_err(|mut err| {
					remap(&mut err.0, &map);
					err
				})?;

			for (index, result_set) in result_sets.into_iter().enumerate() {
				let layout = Arc::unwrap_or_clone(result_set.layout);
				match index {
					0 => node.layout = layout,
					_ if layout != node.layout => {
						return Err(internal_error!(
							"remote result set {} of {} differs in columns from the first result set",
							index,
							address
						));
					}
					_ => {}
				}
				node.rows.extend(result_set.rows);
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
	fn next<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Next, ValueError> {
		Ok(self.rows.pop_front().into())
	}

	fn describe(&self) -> (&'static str, String) {
		("RemoteFetchNode", String::new())
	}

	fn children(&self) -> Vec<&dyn QueryNode> {
		Vec::new()
	}
}
