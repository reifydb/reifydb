// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;
use reifydb_core::{
	error::diagnostic::ephemeral_subscription,
	interface::catalog::{
		ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome},
		flow::FlowId,
		policy::SessionOp,
	},
};
use reifydb_flow::compiler::compile_subscription_flow_ephemeral;
use reifydb_policy::inject_from_policies;
use reifydb_rql_compiler::query::QueryPlan;
use reifydb_rql_syntax::{ast::parse_str, bump::Sources};
use reifydb_transaction::transaction::{Transaction, deny_default::DenyDefault, query::QueryTransaction};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{duration::Duration, ephemeral_subscription::hydration_rows::HydrationRows},
};
use tracing::instrument;

use crate::{
	ephemeral_subscription::{EphemeralSubscriptionContext, EphemeralSubscriptionServiceRef},
	policy::PolicyEvaluator,
	vm::{executor::Executor, volcano::partition_parameter::scan_partitions},
};

impl Executor {
	#[instrument(name = "executor::ephemeral_subscribe", level = "debug", skip(self, txn, params, options), fields(query = %query))]
	pub fn ephemeral_subscribe(
		&self,
		txn: &mut QueryTransaction,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
	) -> Result<EphemeralSubscribeOutcome, ValueError> {
		if options.hydration.rows_max == Some(HydrationRows::new(0)) {
			return Err(ValueError(Box::new(ephemeral_subscription::hydration_rows_max_zero())));
		}
		if let Some(throttle) = options.throttle.filter(Duration::is_negative) {
			return Err(ValueError(Box::new(ephemeral_subscription::negative_throttle(throttle))));
		}
		if let Some(linger) = options.linger.filter(Duration::is_negative) {
			return Err(ValueError(Box::new(ephemeral_subscription::negative_linger(linger))));
		}
		let source: Arc<str> = Arc::from(query);
		let bump = Bump::new();
		let sources = Sources::new();
		let mut statements = parse_str(&bump, &source)?;
		if statements.len() != 1 {
			return Err(ValueError(Box::new(ephemeral_subscription::single_statement_required(
				"Ephemeral subscription endpoint requires exactly one statement",
			))));
		}

		let symbols = self.setup_symbols(&params, &mut Transaction::Query(&mut *txn))?;
		PolicyEvaluator::new(&self.0, &symbols).enforce_session_policy(
			&mut Transaction::Query(&mut *txn),
			SessionOp::EphemeralSubscription,
			DenyDefault::new(true),
		)?;

		let mut tx = Transaction::Query(txn);
		let Some((plan, named_system_columns)) = self.compiler.compile_query_plan(
			&bump,
			&sources,
			&mut tx,
			statements.remove(0),
			inject_from_policies,
		)?
		else {
			return Err(ValueError(Box::new(ephemeral_subscription::single_statement_required(
				"Ephemeral subscription endpoint requires exactly one statement",
			))));
		};

		let plan = match plan {
			QueryPlan::RemoteScan(remote) => {
				return Ok(EphemeralSubscribeOutcome::Remote {
					address: remote.address,
					body: remote.remote_rql,
					token: remote.token,
				});
			}
			plan => plan,
		};

		let partitions = scan_partitions(&plan, &self.catalog, &mut tx, &symbols)?;
		let sub_service = self.ioc.resolve::<EphemeralSubscriptionServiceRef>()?;
		let id = sub_service.next_id();
		let flow_dag = compile_subscription_flow_ephemeral(
			&self.catalog,
			&self.routines,
			&mut tx,
			plan,
			id,
			FlowId(id.0),
		)?;
		let ctx = EphemeralSubscriptionContext {
			id,
			identity: tx.identity(),
			symbols,
			params,
			named_system_columns,
			partitions,
		};
		sub_service.register_ephemeral_subscription(flow_dag, options.hydration.enabled, ctx, &mut tx)?;
		Ok(EphemeralSubscribeOutcome::Local {
			id,
		})
	}
}
