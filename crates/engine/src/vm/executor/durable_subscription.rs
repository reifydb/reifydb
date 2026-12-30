// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::policy::DurableSubscriptionOp;
use reifydb_transaction_api::transaction::{Transaction, query::QueryTransaction};
use reifydb_value::{error::ValueError, params::Params};
use tracing::instrument;

use crate::{policy::PolicyEvaluator, vm::executor::Executor};

impl Executor {
	#[instrument(name = "executor::durable_subscription_authorize_connect", level = "debug", skip(self, txn))]
	pub fn durable_subscription_authorize_connect(
		&self,
		txn: &mut QueryTransaction,
		namespace: &str,
		name: &str,
	) -> Result<(), ValueError> {
		let identity = Transaction::Query(&mut *txn).identity();
		let symbols = self.setup_symbols(&Params::None, &mut Transaction::Query(&mut *txn))?;
		PolicyEvaluator::new(&self.0, &symbols).enforce_durable_subscription_policy(
			&mut Transaction::Query(&mut *txn),
			identity,
			namespace,
			name,
			DurableSubscriptionOp::Connect,
		)
	}
}
