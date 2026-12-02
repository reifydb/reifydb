// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_single_threaded))]
use std::collections::HashMap;
use std::collections::VecDeque;
#[cfg(not(reifydb_single_threaded))]
use std::sync::Arc;

use arrow_array::RecordBatch;
use reifydb_core::value::column::headers::ColumnHeaders;
#[cfg(not(reifydb_single_threaded))]
use reifydb_evaluate::stack::Variable;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::{params::Params, value::Value};
use tracing::instrument;
#[cfg(not(reifydb_single_threaded))]
use {reifydb_core::value::batch::scalar::is_scalar, reifydb_core::value::batch::scalar::scalar_value};

use crate::vm::volcano::query::{QueryContext, QueryNode};

#[allow(dead_code)]
pub(crate) struct RemoteFetchNode {
	address: String,
	token: Option<String>,
	remote_rql: String,
	variable_names: Vec<String>,
	batches: VecDeque<RecordBatch>,
	headers: Option<ColumnHeaders>,
}

impl RemoteFetchNode {
	pub fn new(address: String, token: Option<String>, remote_rql: String, variable_names: Vec<String>) -> Self {
		Self {
			address,
			token,
			remote_rql,
			variable_names,
			batches: VecDeque::new(),
			headers: None,
		}
	}
}

impl QueryNode for RemoteFetchNode {
	#[instrument(level = "trace", skip_all, name = "volcano::scan::remote::initialize")]
	fn initialize<'a>(&mut self, _rx: &mut Transaction<'a>, _ctx: &QueryContext) -> Result<(), ValueError> {
		#[cfg(not(reifydb_single_threaded))]
		{
			if let Some(ref registry) = _ctx.services.remote_registry {
				let mut named_params: HashMap<String, Value> = HashMap::new();
				for var_name in &self.variable_names {
					if let Some(Variable::Columns {
						batch,
					}) = _ctx.symbols.get(var_name) && is_scalar(batch)
					{
						named_params.insert(var_name.clone(), scalar_value(batch)?);
					}
				}

				let params = if named_params.is_empty() {
					_ctx.params.clone()
				} else if let Params::Named(ref existing) = _ctx.params {
					let mut merged = named_params;
					for (k, v) in existing.iter() {
						merged.insert(k.clone(), v.clone());
					}
					Params::Named(Arc::new(merged))
				} else {
					Params::Named(Arc::new(named_params))
				};

				let frames = registry.forward_query(
					&self.address,
					&self.remote_rql,
					params,
					self.token.as_deref(),
				)?;

				for frame in frames {
					let batch = frame.batch;
					if self.headers.is_none() {
						self.headers = Some(ColumnHeaders::from_batch(&batch));
					}
					self.batches.push_back(batch);
				}
			}
		}
		Ok(())
	}

	#[instrument(level = "trace", skip_all, name = "volcano::scan::remote::next")]
	fn next<'a>(
		&mut self,
		_rx: &mut Transaction<'a>,
		_ctx: &mut QueryContext,
	) -> Result<Option<RecordBatch>, ValueError> {
		Ok(self.batches.pop_front())
	}

	fn headers(&self) -> Option<ColumnHeaders> {
		self.headers.clone()
	}
}
