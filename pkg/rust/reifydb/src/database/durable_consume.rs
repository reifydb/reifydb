// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::error::diagnostic::subsystem::feature_disabled;
use reifydb_sub_subscription_durable::consumer::DurableSubscriptionConsumers;
use reifydb_value::{
	error::ValueError,
	value::{identity::IdentityId, uuid::Uuid7},
};

use crate::{
	database::Database,
	durable_consume::{DurableConsumeOptions, DurableConsumer, DurableMark, DurableRecord},
};

impl Database {
	pub fn durable_consume_as_root<F>(
		&self,
		subscription: &str,
		worker: &str,
		options: DurableConsumeOptions,
		callback: F,
	) -> Result<DurableConsumer, ValueError>
	where
		F: Fn(&DurableRecord) -> DurableMark + Send + Sync + 'static,
	{
		self.durable_consume_as(IdentityId::root(), subscription, worker, options, callback)
	}

	pub fn durable_consume_as<F>(
		&self,
		identity: IdentityId,
		subscription: &str,
		worker: &str,
		options: DurableConsumeOptions,
		callback: F,
	) -> Result<DurableConsumer, ValueError>
	where
		F: Fn(&DurableRecord) -> DurableMark + Send + Sync + 'static,
	{
		let consumers = self
			.engine
			.ioc()
			.try_resolve::<DurableSubscriptionConsumers>()
			.ok_or_else(|| ValueError(Box::new(feature_disabled("sub_flow"))))?;
		let connection = Uuid7::generate(self.engine.clock(), self.engine.rng());
		DurableConsumer::start(consumers, connection, identity, subscription, worker, options, callback)
	}
}
