// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{actors::flow::ScannedRows, internal_error, key::any::TaggedKey};
use reifydb_engine::engine::StandardEngine;
use reifydb_runtime::{
	actor::{
		context::Context,
		system::{ActorConfig, ActorHandle},
		traits::{Actor, Directive},
	},
	context::transaction::TransactionContext,
};
use reifydb_value::error::ValueError;

pub type RowScannerHandle = ActorHandle<RowScan>;

pub type RowScanReply = Box<dyn FnOnce(Result<ScannedRows, ValueError>) + Send>;

pub struct RowScan {
	pub keys: Vec<EncodedKey>,
	pub reply: RowScanReply,
}

pub struct RowScanner {
	engine: StandardEngine,
}

impl RowScanner {
	pub fn new(engine: StandardEngine) -> Self {
		Self {
			engine,
		}
	}
}

pub(crate) fn scan_rows(engine: &StandardEngine, keys: Vec<EncodedKey>) -> Result<ScannedRows, ValueError> {
	if keys.is_empty() {
		return Ok(Vec::new());
	}
	let tagged = keys
		.iter()
		.map(|key| TaggedKey::decode(key).ok_or_else(|| internal_error!("an expired view row key must decode")))
		.collect::<Result<Vec<TaggedKey>, ValueError>>()?;
	let (_, lease) = engine.acquire_current_snapshot_lease()?;
	let query = engine.multi().begin_query_at_version(engine.multi().generate_transaction_id(), &lease)?;
	let found = query.get(&TransactionContext::system(engine.runtime_context().clone()), &tagged)?;
	Ok(keys.into_iter()
		.zip(found)
		.map(|(key, row)| (key, row.map(|row| row.into_multi_version_row().bytes)))
		.collect())
}

impl Actor for RowScanner {
	type State = ();
	type Message = RowScan;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		(msg.reply)(scan_rows(&self.engine, msg.keys));
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}
