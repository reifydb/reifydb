// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::num::NonZeroU64;

use reifydb_core::{
	actors::flow::ForgetScanned,
	interface::{catalog::flow::OperatorId, store::RowLimit},
	internal_err,
	key::operator::state::{KeyspaceId, group::GroupId, mask::KeyspaceMask},
	state::timer::sweep_order,
};
use reifydb_runtime::actor::{
	context::Context,
	system::{ActorConfig, ActorHandle},
	traits::{Actor, Directive},
};
use reifydb_store_operator::{api::StateRead, store::OperatorStore};
use reifydb_value::error::ValueError;

pub mod rows;

pub const FORGET_SCAN_ROWS: u64 = 4_096;

pub type ForgetScannerHandle = ActorHandle<ForgetScan>;

pub type ForgetScanReply = Box<dyn FnOnce(Result<ForgetScanned, ValueError>) + Send>;

pub struct ForgetScan {
	pub operator: OperatorId,
	pub groups: Vec<GroupId>,
	pub reply: ForgetScanReply,
}

pub struct ForgetScanner {
	operators: OperatorStore,
}

impl ForgetScanner {
	pub fn new(operators: OperatorStore) -> Self {
		Self {
			operators,
		}
	}
}

pub(crate) fn scan_groups(
	operators: &OperatorStore,
	operator: OperatorId,
	groups: &[GroupId],
	rows: u64,
) -> Result<ForgetScanned, ValueError> {
	let Some(limit) = NonZeroU64::new(rows) else {
		return internal_err!("a forget scan of operator {} may read no rows", operator);
	};
	let stored = KeyspaceMask::of((0..=KeyspaceId::NODE_COUNTER.0).map(KeyspaceId));
	let ordered = sweep_order(groups);
	let page = operators.group_pages(operator, &ordered, RowLimit::new(limit), stored)?;
	let cut = match page.has_more {
		true => page.items.last().and_then(|(key, _)| key.group()),
		false => None,
	};
	Ok(ForgetScanned {
		operator,
		whole: ordered.into_iter().take_while(|group| Some(*group) != cut).collect(),
		rows: page.items,
	})
}

impl Actor for ForgetScanner {
	type State = ();
	type Message = ForgetScan;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut Self::State, msg: Self::Message, _ctx: &Context<Self::Message>) -> Directive {
		(msg.reply)(scan_groups(&self.operators, msg.operator, &msg.groups, FORGET_SCAN_ROWS));
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new()
	}
}

#[cfg(test)]
mod tests;
