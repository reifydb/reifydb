// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use reifydb_catalog_api::vtable::{BaseVTable, Batch, VTableContext};
use reifydb_core::util::ioc::IocContainer;
use reifydb_model::interface::catalog::{
	durable_subscription::{DurableSubscriptionConsumerStats, DurableSubscriptionInspectorRef},
	id::object::DurableSubscriptionId,
	vtable::VTable,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::{CatalogStore, system::SystemCatalog};

pub struct SystemSubscriptionDurable {
	pub(crate) vtable: Arc<VTable>,
	exhausted: bool,
	ioc: IocContainer,
}

impl SystemSubscriptionDurable {
	pub fn new(ioc: IocContainer) -> Self {
		Self {
			vtable: SystemCatalog::get_system_subscriptions_durable_table().clone(),
			exhausted: false,
			ioc,
		}
	}
}

impl BaseVTable for SystemSubscriptionDurable {
	fn initialize(&mut self, _txn: &mut Transaction<'_>, _ctx: VTableContext) -> Result<(), ValueError> {
		self.exhausted = false;
		Ok(())
	}

	fn next(&mut self, txn: &mut Transaction<'_>) -> Result<Option<Batch>, ValueError> {
		if self.exhausted {
			return Ok(None);
		}

		let consumers: HashMap<DurableSubscriptionId, DurableSubscriptionConsumerStats> =
			match self.ioc.try_resolve::<DurableSubscriptionInspectorRef>() {
				Some(inspector) => inspector
					.durable_subscription_consumers()
					.into_iter()
					.map(|consumer| (consumer.subscription, consumer))
					.collect(),
				None => HashMap::new(),
			};

		let rows = CatalogStore::list_durable_subscriptions_all(txn)?
			.into_iter()
			.map(|subscription| {
				let consumer = consumers.get(&subscription.id);
				vec![
					Value::uint64(subscription.id.0),
					Value::uint64(subscription.namespace.0),
					Value::utf8(subscription.name),
					Value::IdentityId(subscription.owner),
					Value::uint64(subscription.view.0),
					consumer.map_or(Value::none_of(ValueType::Utf8), |c| {
						Value::utf8(c.consumer_id.as_str())
					}),
					consumer.map_or(Value::none_of(ValueType::IdentityId), |c| {
						Value::IdentityId(c.identity)
					}),
					consumer.map_or(Value::none_of(ValueType::Utf8), |c| {
						Value::utf8(c.worker.as_str())
					}),
					consumer.map_or(Value::none_of(ValueType::DateTime), |c| {
						Value::DateTime(c.since)
					}),
				]
			})
			.collect();

		self.exhausted = true;
		Ok(Some(Batch::new(
			&self.vtable,
			&[
				"id",
				"namespace_id",
				"name",
				"owner_id",
				"view_id",
				"consumer_id",
				"consumer_identity",
				"worker",
				"consumer_since",
			],
			rows,
		)?))
	}

	fn vtable(&self) -> &VTable {
		&self.vtable
	}
}
