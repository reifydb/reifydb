// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::Bump;
use reifydb_core::{
	error::diagnostic::subscription,
	interface::catalog::{
		flow::FlowId,
		policy::SessionOp,
		subscription::{SubscribeOptions, SubscribeOutcome},
	},
};
use reifydb_flow::compiler::compile_subscription_flow_ephemeral;
use reifydb_policy::inject_from_policies;
use reifydb_rql::query::QueryPlan;
use reifydb_rql_frontend::ast::parse_str;
use reifydb_transaction::transaction::{Transaction, deny_default::DenyDefault, query::QueryTransaction};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{duration::Duration, subscription::hydration_rows::HydrationRows},
};
use tracing::instrument;

use crate::{
	policy::PolicyEvaluator,
	subscription::{SubscriptionContext, SubscriptionServiceRef},
	vm::{executor::Executor, volcano::partition_parameter::scan_partitions},
};

impl Executor {
	#[instrument(name = "executor::subscribe", level = "debug", skip(self, txn, params, options), fields(query = %query))]
	pub fn subscribe(
		&self,
		txn: &mut QueryTransaction,
		query: &str,
		params: Params,
		options: SubscribeOptions,
	) -> Result<SubscribeOutcome, ValueError> {
		if options.hydration.rows_max == Some(HydrationRows::new(0)) {
			return Err(ValueError(Box::new(subscription::hydration_rows_max_zero())));
		}
		if let Some(throttle) = options.throttle.filter(Duration::is_negative) {
			return Err(ValueError(Box::new(subscription::negative_throttle(throttle))));
		}
		if let Some(linger) = options.linger.filter(Duration::is_negative) {
			return Err(ValueError(Box::new(subscription::negative_linger(linger))));
		}
		let bump = Bump::new();
		let mut statements = parse_str(&bump, query)?;
		if statements.len() != 1 {
			return Err(ValueError(Box::new(subscription::single_statement_required(
				"Subscription endpoint requires exactly one statement",
			))));
		}

		let symbols = self.setup_symbols(&params, &mut Transaction::Query(&mut *txn))?;
		PolicyEvaluator::new(&self.0, &symbols).enforce_session_policy(
			&mut Transaction::Query(&mut *txn),
			SessionOp::Subscription,
			DenyDefault::new(true),
		)?;

		let mut tx = Transaction::Query(txn);
		let Some((plan, named_system_columns)) = self.compiler.compile_query_plan_with_policy(
			&bump,
			&mut tx,
			statements.remove(0),
			inject_from_policies,
		)?
		else {
			return Err(ValueError(Box::new(subscription::single_statement_required(
				"Subscription endpoint requires exactly one statement",
			))));
		};

		let plan = match plan {
			QueryPlan::RemoteScan(remote) => {
				return Ok(SubscribeOutcome::Remote {
					address: remote.address,
					body: remote.remote_rql,
					token: remote.token,
				});
			}
			plan => plan,
		};

		let partitions = scan_partitions(&plan, &self.catalog, &mut tx, &symbols)?;
		let sub_service = self.ioc.resolve::<SubscriptionServiceRef>()?;
		let id = sub_service.next_id();
		let flow_dag = compile_subscription_flow_ephemeral(
			&self.catalog,
			&self.routines,
			&mut tx,
			plan,
			id,
			FlowId(id.0),
		)?;
		let ctx = SubscriptionContext {
			id,
			identity: tx.identity(),
			symbols,
			params,
			named_system_columns,
			partitions,
		};
		sub_service.register_subscription(flow_dag, options.hydration.enabled, ctx, &mut tx)?;
		Ok(SubscribeOutcome::Local {
			id,
		})
	}
}
