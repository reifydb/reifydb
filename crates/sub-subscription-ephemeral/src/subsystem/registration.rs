// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::layout::RowLayout;
use reifydb_engine_api::ephemeral_subscription::EphemeralSubscriptionContext;
use reifydb_flow::context::FlowContext;
use reifydb_flow_async::{engine::FlowEngineInner, operator::apply::ApplyOperator};
use reifydb_model::{
	flow::{dag::FlowDag, operator::OperatorDef},
	operator_with::ApplyWith,
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::delivery::{
	DeliveryBuffer,
	buffer::SubscriptionBuffer,
	sink::{EnumNames, EphemeralSinkSubscriptionOperator},
};

pub(crate) fn register_ephemeral_flow(
	engine: &mut FlowEngineInner,
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	flow: FlowDag,
	ctx: &EphemeralSubscriptionContext,
	delivery: Arc<DeliveryBuffer>,
	buffer: Arc<Mutex<SubscriptionBuffer>>,
) -> Result<(), ValueError> {
	let flow_ctx = Arc::new(FlowContext {
		identity: ctx.identity,
		symbols: ctx.symbols.clone(),
		params: ctx.params.clone(),
	});
	for operator_id in flow.topological_order() {
		let operator = flow.get_operator(operator_id).unwrap();
		match &operator.ty {
			OperatorDef::SinkEphemeralSubscription {
				..
			} => {
				let parent_layout = engine
					.operator(flow.id, operator.inputs[0])
					.expect("Parent operator not found")
					.output_layout()?;
				let parent_user_layout =
					parent_layout.as_ref().map(RowLayout::user_layout).transpose()?;
				let names = enum_names(catalog, txn, parent_user_layout.as_ref())?;
				let op = EphemeralSinkSubscriptionOperator::new(
					*operator_id,
					ctx.id,
					&ctx.named_system_columns,
					names,
					delivery.clone(),
					buffer.clone(),
				)
				.with_input_layout(parent_layout.clone());
				engine.insert_operator(
					flow.id,
					*operator_id,
					Box::new(
						ApplyOperator::new(
							parent_user_layout,
							*operator_id,
							Box::new(op),
							&ApplyWith::default(),
						)?
						.with_input_layout(parent_layout),
					),
				);
			}
			_ => {
				engine.add_core(txn, &flow, operator, &flow_ctx)?;
			}
		}
	}
	engine.register_flow_dag(txn, flow)?;
	Ok(())
}

fn enum_names(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	layout: Option<&RowLayout>,
) -> Result<EnumNames, ValueError> {
	let mut names = HashMap::new();
	for column in layout.map(RowLayout::columns).into_iter().flatten() {
		let Some(id) = column.field_type.sumtype else {
			continue;
		};
		if names.contains_key(&id) {
			continue;
		}
		let sumtype = catalog.get_sumtype(txn, id)?;
		let namespace = catalog.get_namespace(txn, sumtype.namespace)?;
		let variants = sumtype.variants.into_iter().map(|variant| (variant.tag, variant.name)).collect();
		names.insert(id, (format!("{}::{}", namespace.name(), sumtype.name), variants));
	}
	Ok(EnumNames::new(names))
}
