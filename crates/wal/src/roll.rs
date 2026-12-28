// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_runtime::actor::{
	context::Context,
	system::ActorConfig,
	traits::{Actor, Directive},
};

use crate::{
	body::Body,
	device::{Append, Flush, Roll},
	wal::Wal,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RollMessage {
	Switched,
}

pub(crate) struct RollActor<T, L> {
	wal: Wal<T, L>,
}

impl<T, L> RollActor<T, L> {
	pub(crate) fn new(wal: Wal<T, L>) -> Self {
		Self {
			wal,
		}
	}
}

impl<T: Body + Send + Sync + 'static, L: Append + Flush + Roll> Actor for RollActor<T, L> {
	type State = ();

	type Message = RollMessage;

	fn init(&self, _ctx: &Context<RollMessage>) {}

	fn handle(&self, _state: &mut (), _message: RollMessage, ctx: &Context<RollMessage>) -> Directive {
		if let Err(error) = self.wal.sync() {
			panic!("the wal roll actor could not flush after a file switch: {error}");
		}
		if let Err(error) = self.wal.device().prepare() {
			panic!("the wal roll actor could not prepare the next log file: {error}");
		}
		if ctx.is_cancelled() {
			return Directive::Stop;
		}
		Directive::Continue
	}

	fn config(&self) -> ActorConfig {
		ActorConfig::new().mailbox_capacity(1)
	}
}
