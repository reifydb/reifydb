// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_single_threaded))]
pub mod callback;
mod connect;
mod park;
mod run;
mod settle;
mod state;

pub mod limit;
pub mod request;
#[cfg(feature = "testing")]
pub mod testing;

use std::{
	collections::{BTreeMap, HashMap},
	future::pending,
	mem::take,
	sync::{Arc, OnceLock, atomic::AtomicBool},
};

use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{
	error::diagnostic::durable_subscription::{consumer_taken_over, identity_changed, over_limit},
	interface::catalog::{
		durable_subscription::DurableSubscriptionConsumerStats, id::object::DurableSubscriptionId,
	},
	internal_error,
};
#[cfg(not(reifydb_single_threaded))]
use reifydb_runtime::shutdown::ShutdownErrors;
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_subscription::delivery::{DurableConsumerId, DurableSubscriptionDelivery};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::{duration::Duration, identity::IdentityId, uuid::Uuid7},
};
use tokio::task::{JoinHandle, spawn_blocking};

#[cfg(not(reifydb_single_threaded))]
use self::callback::CallbackThreads;
#[cfg(feature = "testing")]
use self::testing::{ConsumerPoint, Continue, InstalledConsumerHooks};
use self::{
	connect::{CONSUMERS_HELP, Resolved, resolve},
	limit::DurableConsumers,
	request::{Acknowledgement, ConsumeRequest, Consuming},
	run::ConsumerActor,
	settle::{ACKNOWLEDGE, EXTEND, outcomes},
	state::{CloseCause, ConsumerShared, Flight},
};

const CONNECT: &str = "durable subscription connect";

#[derive(Clone)]
pub struct DurableSubscriptionConsumers(Arc<Inner>);

struct Inner {
	engine: StandardEngine,
	connections: Mutex<HashMap<Uuid7, ConnectionConsumers>>,
	subscriptions: Mutex<BTreeMap<DurableSubscriptionId, Arc<ConsumerShared>>>,
	#[cfg(not(reifydb_single_threaded))]
	callbacks: CallbackThreads,
}

#[derive(Default)]
struct ConnectionConsumers {
	next: u64,
	live: BTreeMap<DurableConsumerId, Arc<ConsumerShared>>,
}

pub(crate) async fn blocking<T, F>(operation: &'static str, f: F) -> Result<T, ValueError>
where
	T: Send + 'static,
	F: FnOnce() -> Result<T, ValueError> + Send + 'static,
{
	joined(operation, spawn_blocking(f)).await
}

pub(crate) async fn joined<T>(
	operation: &'static str,
	handle: JoinHandle<Result<T, ValueError>>,
) -> Result<T, ValueError> {
	match handle.await {
		Ok(result) => result,
		Err(error) if error.is_cancelled() => pending().await,
		Err(error) => Err(internal_error!("{}: blocking task error: {:?}", operation, error)),
	}
}

impl DurableSubscriptionConsumers {
	pub fn new(engine: StandardEngine) -> Self {
		Self(Arc::new(Inner {
			engine,
			connections: Mutex::new(HashMap::new()),
			subscriptions: Mutex::new(BTreeMap::new()),
			#[cfg(not(reifydb_single_threaded))]
			callbacks: CallbackThreads::default(),
		}))
	}

	pub async fn consume(
		&self,
		connection: Uuid7,
		identity: IdentityId,
		request: ConsumeRequest,
		delivery: Arc<dyn DurableSubscriptionDelivery>,
	) -> Result<Result<Consuming, Diagnostic>, ValueError> {
		let this = self.clone();
		blocking(CONNECT, move || this.consume_blocking(connection, identity, request, delivery)).await
	}

	pub fn consume_blocking(
		&self,
		connection: Uuid7,
		identity: IdentityId,
		request: ConsumeRequest,
		delivery: Arc<dyn DurableSubscriptionDelivery>,
	) -> Result<Result<Consuming, Diagnostic>, ValueError> {
		Ok(match resolve(&self.0.engine, identity, &request)? {
			Ok(resolved) => self.register(connection, identity, request.worker, resolved, delivery),
			Err(refusal) => Err(refusal),
		})
	}

	pub async fn acknowledge(
		&self,
		connection: Uuid7,
		consumer: DurableConsumerId,
		ack: Acknowledgement,
	) -> Result<Result<Vec<String>, Diagnostic>, ValueError> {
		let this = self.clone();
		blocking(ACKNOWLEDGE, move || this.acknowledge_blocking(connection, consumer, ack)).await
	}

	pub fn acknowledge_blocking(
		&self,
		connection: Uuid7,
		consumer: DurableConsumerId,
		ack: Acknowledgement,
	) -> Result<Result<Vec<String>, Diagnostic>, ValueError> {
		let Some(shared) = self.find(connection, consumer) else {
			return Ok(Ok(outcomes(ack).into_iter().map(|(token, _)| token).collect()));
		};
		settle::acknowledge(&self.0.engine, &shared, ack)
	}

	pub async fn extend(
		&self,
		connection: Uuid7,
		consumer: DurableConsumerId,
		tokens: Vec<String>,
		by: Duration,
	) -> Result<Result<Vec<String>, Diagnostic>, ValueError> {
		let this = self.clone();
		blocking(EXTEND, move || this.extend_blocking(connection, consumer, tokens, by)).await
	}

	pub fn extend_blocking(
		&self,
		connection: Uuid7,
		consumer: DurableConsumerId,
		tokens: Vec<String>,
		by: Duration,
	) -> Result<Result<Vec<String>, Diagnostic>, ValueError> {
		let Some(shared) = self.find(connection, consumer) else {
			return Ok(Ok(tokens));
		};
		settle::extend(&self.0.engine, &shared, tokens, by)
	}

	pub fn is_live(&self, connection: Uuid7, consumer: DurableConsumerId) -> bool {
		self.find(connection, consumer).is_some()
	}

	pub fn cancel(&self, connection: Uuid7, consumers: &[DurableConsumerId]) {
		for consumer in consumers {
			if let Some(shared) = self.find(connection, *consumer) {
				shared.close(CloseCause::Cancelled);
				self.remove(&shared);
			}
		}
	}

	pub fn close_identity_changed(&self, connection: Uuid7) {
		let live: Vec<Arc<ConsumerShared>> = match self.0.connections.lock().get(&connection) {
			Some(consumers) => consumers.live.values().cloned().collect(),
			None => return,
		};
		for shared in live {
			shared.close(CloseCause::Closed(identity_changed(&shared.id.format())));
			self.remove(&shared);
		}
	}

	pub fn close_connection(&self, connection: Uuid7) {
		let live: Vec<Arc<ConsumerShared>> = {
			let mut connections = self.0.connections.lock();
			let mut subscriptions = self.0.subscriptions.lock();
			let Some(consumers) = connections.remove(&connection) else {
				return;
			};
			let live: Vec<Arc<ConsumerShared>> = consumers.live.into_values().collect();
			for shared in &live {
				if subscriptions.get(&shared.subscription).is_some_and(|live| Arc::ptr_eq(live, shared))
				{
					subscriptions.remove(&shared.subscription);
				}
			}
			live
		};
		#[cfg(feature = "testing")]
		if let Some(InstalledConsumerHooks(hooks)) = self.0.engine.ioc().try_resolve::<InstalledConsumerHooks>()
			&& hooks.on_point(ConsumerPoint::ConnectionRemoved(connection)) == Continue::Crash
		{
			panic!("simulated crash after connection {:?} left the registry", connection);
		}
		for shared in live {
			shared.close(CloseCause::Disconnected);
		}
	}

	pub fn close_all(&self) {
		let live: Vec<Arc<ConsumerShared>> = {
			let mut connections = self.0.connections.lock();
			let mut subscriptions = self.0.subscriptions.lock();
			connections.clear();
			take(&mut *subscriptions).into_values().collect()
		};
		for shared in live {
			shared.close(CloseCause::Disconnected);
		}
	}

	#[cfg(not(reifydb_single_threaded))]
	pub(crate) fn callback_done(&self, connection: Uuid7, consumer: DurableConsumerId) {
		if let Some(shared) = self.find(connection, consumer) {
			shared.settled();
		}
	}

	#[cfg(not(reifydb_single_threaded))]
	pub(crate) fn join_callbacks(&self) -> Result<(), ValueError> {
		let mut errors = ShutdownErrors::new("durable subscription");
		self.0.callbacks.join(&mut errors);
		errors.finish()
	}

	pub fn consumer_stats(&self) -> Vec<DurableSubscriptionConsumerStats> {
		self.0.subscriptions
			.lock()
			.values()
			.map(|shared| DurableSubscriptionConsumerStats {
				subscription: shared.subscription,
				consumer_id: shared.id.format(),
				identity: shared.identity,
				worker: shared.worker.clone(),
				since: shared.since,
			})
			.collect()
	}

	pub(crate) fn engine(&self) -> &StandardEngine {
		&self.0.engine
	}

	pub(crate) fn remove(&self, shared: &Arc<ConsumerShared>) {
		let mut connections = self.0.connections.lock();
		let mut subscriptions = self.0.subscriptions.lock();
		if let Some(consumers) = connections.get_mut(&shared.connection)
			&& consumers.live.get(&shared.id).is_some_and(|live| Arc::ptr_eq(live, shared))
		{
			consumers.live.remove(&shared.id);
		}
		if subscriptions.get(&shared.subscription).is_some_and(|live| Arc::ptr_eq(live, shared)) {
			subscriptions.remove(&shared.subscription);
		}
	}

	fn find(&self, connection: Uuid7, consumer: DurableConsumerId) -> Option<Arc<ConsumerShared>> {
		self.0.connections.lock().get(&connection).and_then(|consumers| consumers.live.get(&consumer).cloned())
	}

	fn register(
		&self,
		connection: Uuid7,
		identity: IdentityId,
		worker: String,
		resolved: Resolved,
		delivery: Arc<dyn DurableSubscriptionDelivery>,
	) -> Result<Consuming, Diagnostic> {
		let mut connections = self.0.connections.lock();
		let mut subscriptions = self.0.subscriptions.lock();

		let previous = subscriptions.get(&resolved.subscription).cloned();
		let live = connections.get(&connection).map_or(0, |consumers| consumers.live.len());
		let freed = usize::from(previous.as_ref().is_some_and(|previous| previous.connection == connection));
		if live - freed >= DurableConsumers::MAX.consumers() {
			return Err(over_limit(
				"durable consumers on this connection",
				&(live - freed + 1).to_string(),
				&DurableConsumers::MAX.consumers().to_string(),
				CONSUMERS_HELP,
			));
		}

		if let Some(previous) = previous {
			previous.close(CloseCause::Closed(consumer_taken_over(
				&previous.id.format(),
				&previous.qualified(),
			)));
			if let Some(consumers) = connections.get_mut(&previous.connection) {
				consumers.live.remove(&previous.id);
			}
		}

		let consumers = connections.entry(connection).or_default();
		consumers.next += 1;
		let id = DurableConsumerId(consumers.next);

		let shared = Arc::new(ConsumerShared {
			id,
			connection,
			subscription: resolved.subscription,
			queue: resolved.queue,
			namespace: resolved.namespace,
			name: resolved.name,
			identity,
			worker,
			since: self.0.engine.clock().now(),
			batch: resolved.batch,
			lease_ttl: resolved.lease_ttl,
			delivery,
			flight: Mutex::new(Flight::default()),
			close: Mutex::new(None),
			woken: AtomicBool::new(false),
			actor: OnceLock::new(),
		});
		let subscription = shared.qualified();

		consumers.live.insert(id, shared.clone());
		subscriptions.insert(resolved.subscription, shared.clone());
		let handle = self
			.0
			.engine
			.spawner()
			.spawn_subscription("durable-consumer", ConsumerActor::new(self.clone(), shared.clone()));
		shared.actor.get_or_init(|| handle.actor_ref().clone());

		Ok(Consuming {
			consumer: id,
			subscription,
		})
	}
}

#[cfg(test)]
mod tests;
