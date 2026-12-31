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
pub enum WriteMessage {
	Appended,
}

pub(crate) struct WriteActor<T, L> {
	wal: Wal<T, L>,
}

impl<T, L> WriteActor<T, L> {
	pub(crate) fn new(wal: Wal<T, L>) -> Self {
		Self {
			wal,
		}
	}
}

impl<T: Body + Send + Sync + 'static, L: Append + Flush + Roll> Actor for WriteActor<T, L> {
	type State = ();

	type Message = WriteMessage;

	fn init(&self, _ctx: &Context<WriteMessage>) {}

	fn handle(&self, _state: &mut (), _message: WriteMessage, ctx: &Context<WriteMessage>) -> Directive {
		if let Err(error) = self.wal.drain() {
			panic!("the wal write actor could not write to the commit log: {error}");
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
