// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_engine_api::{
	engine::runtime::EphemeralSubscribeDone,
	ephemeral_subscription::{EphemeralSubscriptionContext, EphemeralSubscriptionServiceRef},
};
use reifydb_flow::compiler::compile_subscription_flow_ephemeral;
use reifydb_model::{
	error::diagnostic::ephemeral_subscription,
	flow::dag::FlowDag,
	interface::catalog::{
		ephemeral_subscription::{
			EphemeralSubscribeOptions, EphemeralSubscribeOutcome, EphemeralSubscriptionRows,
		},
		flow::FlowId,
		policy::SessionOp,
	},
};
use reifydb_policy::inject_from_policies;
use reifydb_rql_plan::query::QueryPlan;
use reifydb_rql_syntax::{ast::parse, print::printer::print_mapped};
use reifydb_transaction_api::transaction::{Transaction, deny_default::DenyDefault, query::QueryTransaction};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		duration::Duration,
		ephemeral_subscription::{hydrate_rows::HydrateRows, rows_max::RowsMax},
	},
};
use tracing::instrument;

use crate::{
	policy::PolicyEvaluator,
	vm::{executor::Executor, volcano::partition_parameter::scan_partitions},
};

enum Prepared {
	Remote(EphemeralSubscribeOutcome),
	Local(Box<Registration>),
}

struct Registration {
	service: EphemeralSubscriptionServiceRef,
	flow_dag: FlowDag,
	ctx: EphemeralSubscriptionContext,
}

impl Executor {
	#[instrument(name = "executor::ephemeral_subscribe", level = "debug", skip(self, txn, params, options), fields(query = %query))]
	pub fn ephemeral_subscribe(
		&self,
		txn: &mut QueryTransaction,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
	) -> Result<EphemeralSubscribeOutcome, ValueError> {
		match self.prepare_ephemeral_subscribe(txn, query, params, options)? {
			Prepared::Remote(outcome) => Ok(outcome),
			Prepared::Local(registration) => {
				let id = registration.ctx.id;
				registration.service.register_ephemeral_subscription(
					registration.flow_dag,
					registration.ctx,
					&mut Transaction::Query(txn),
				)?;
				Ok(EphemeralSubscribeOutcome::Local {
					id,
				})
			}
		}
	}

	#[instrument(name = "executor::ephemeral_subscribe_then", level = "debug", skip(self, txn, params, options, done), fields(query = %query))]
	pub fn ephemeral_subscribe_then(
		&self,
		mut txn: QueryTransaction,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
		done: EphemeralSubscribeDone,
	) {
		match self.prepare_ephemeral_subscribe(&mut txn, query, params, options) {
			Err(error) => done(Err(error)),
			Ok(Prepared::Remote(outcome)) => done(Ok(outcome)),
			Ok(Prepared::Local(registration)) => registration.service.register_then(
				registration.flow_dag,
				registration.ctx,
				txn,
				Box::new(move |registered| {
					done(registered.map(|id| EphemeralSubscribeOutcome::Local {
						id,
					}))
				}),
			),
		}
	}

	fn prepare_ephemeral_subscribe(
		&self,
		txn: &mut QueryTransaction,
		query: &str,
		params: Params,
		options: EphemeralSubscribeOptions,
	) -> Result<Prepared, ValueError> {
		refuse_zero_rows(&options.rows)?;
		if let Some(throttle) = options.throttle.filter(Duration::is_negative) {
			return Err(ValueError(Box::new(ephemeral_subscription::negative_throttle(throttle))));
		}
		if let Some(linger) = options.linger.filter(Duration::is_negative) {
			return Err(ValueError(Box::new(ephemeral_subscription::negative_linger(linger))));
		}
		let source: Arc<str> = Arc::from(query);
		let mut statements = parse(&source)?;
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
		let Some((plan, named_system_columns)) =
			self.compiler.compile_query_plan(&mut tx, statements.remove(0), &inject_from_policies)?
		else {
			return Err(ValueError(Box::new(ephemeral_subscription::single_statement_required(
				"Ephemeral subscription endpoint requires exactly one statement",
			))));
		};

		let plan = match plan {
			QueryPlan::RemoteScan(remote) => {
				let (body, map) = print_mapped(&remote.query)?;
				return Ok(Prepared::Remote(EphemeralSubscribeOutcome::Remote {
					address: remote.address,
					body,
					map,
					token: remote.token,
				}));
			}
			plan => plan,
		};

		let partitions = scan_partitions(&plan, &self.catalog, &mut tx, &symbols)?;
		let service = self.ioc.resolve::<EphemeralSubscriptionServiceRef>()?;
		let id = service.next_id();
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
			rows: options.rows,
		};
		tx.start_saving()?;
		Ok(Prepared::Local(Box::new(Registration {
			service,
			flow_dag,
			ctx,
		})))
	}
}

fn refuse_zero_rows(rows: &EphemeralSubscriptionRows) -> Result<(), ValueError> {
	let option = match (rows.hydrate.map(HydrateRows::rows), rows.rows_max.map(RowsMax::rows)) {
		(Some(0), _) => "hydrate",
		(_, Some(0)) => "max_rows",
		_ => return Ok(()),
	};
	Err(ValueError(Box::new(ephemeral_subscription::rows_option_zero(option))))
}
