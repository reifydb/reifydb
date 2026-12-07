// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::value::identity::IdentityId;

use crate::context::{RuntimeContext, statement::StatementContext};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdentityContext {
	pub session: IdentityId,
	pub current: IdentityId,
}

#[derive(Debug)]
pub struct TransactionContext {
	pub identity: IdentityContext,
	pub runtime: RuntimeContext,
	pub statement: StatementContext,
}

impl TransactionContext {
	pub fn new(identity: IdentityId, runtime: RuntimeContext) -> Self {
		let statement = StatementContext {
			time: runtime.clock.now(),
		};
		Self {
			identity: IdentityContext {
				session: identity,
				current: identity,
			},
			runtime,
			statement,
		}
	}

	pub fn system(runtime: RuntimeContext) -> Self {
		Self::new(IdentityId::system(), runtime)
	}

	pub fn with_current(self: &Arc<Self>, id: IdentityId) -> Arc<Self> {
		Arc::new(Self {
			identity: IdentityContext {
				session: self.identity.session,
				current: id,
			},
			runtime: self.runtime.clone(),
			statement: self.statement,
		})
	}

	pub fn with_statement(self: &Arc<Self>, statement: StatementContext) -> Arc<Self> {
		Arc::new(Self {
			identity: self.identity,
			runtime: self.runtime.clone(),
			statement,
		})
	}
}
