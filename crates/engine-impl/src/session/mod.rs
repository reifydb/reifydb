// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(feature = "column")]
mod reads;

use std::{
	collections::HashMap,
	future::Future,
	pin::Pin,
	sync::Arc,
	task::{Context, Poll},
};

use reifydb_core::retry::RetryStrategy;
use reifydb_engine_api::{
	engine::StandardEngine,
	queue::{lookup::find_queue_id, wake::QueueWakeRegistry},
};
use reifydb_model::{
	error::diagnostic::internal::shutdown,
	execution::ExecutionResult,
	interface::catalog::{id::buffer::QueueId, token::Token},
};
use reifydb_runtime::{
	context::{
		clock::{Clock, Instant},
		spawner::TaskError,
	},
	sync::waiter::WaiterHandle,
};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, duration::Duration, identity::IdentityId, queue::claim_count::ClaimCount},
};
use tracing::instrument;

use crate::engine::{
	EngineInternals,
	run::{QueryRun, Step},
};
#[cfg(feature = "column")]
use crate::session::reads::PoolReads;

const CLAIM_RQL: &str = "CALL queue::claim($worker, $queue, $max_n, $lease_ttl)";

pub struct Session {
	engine: StandardEngine,
	identity: IdentityId,
	authenticated: bool,
	token: Option<String>,
}

impl Session {
	pub fn from_token_with_value(engine: StandardEngine, info: &Token) -> Self {
		Self {
			engine,
			identity: info.identity,
			authenticated: true,
			token: Some(info.token.clone()),
		}
	}

	pub fn trusted(engine: StandardEngine, identity: IdentityId) -> Self {
		Self {
			engine,
			identity,
			authenticated: false,
			token: None,
		}
	}

	pub fn anonymous(engine: StandardEngine) -> Self {
		let identity = IdentityId::anonymous();
		Self::trusted(engine, identity)
	}

	#[inline]
	pub fn identity(&self) -> IdentityId {
		self.identity
	}

	#[inline]
	pub fn token(&self) -> Option<&str> {
		self.token.as_deref()
	}

	#[inline]
	pub fn is_authenticated(&self) -> bool {
		self.authenticated
	}

	#[instrument(name = "session::query", level = "debug", skip(self, params), fields(rql = %rql))]
	pub fn query(&self, rql: &str, params: impl Into<Params>) -> ExecutionResult {
		self.engine.query_as(self.identity, rql, params.into())
	}

	#[instrument(name = "session::command", level = "debug", skip(self, params), fields(rql = %rql))]
	pub fn command(&self, rql: &str, params: impl Into<Params>) -> ExecutionResult {
		self.engine.command_as(self.identity, rql, params.into())
	}

	#[instrument(name = "session::admin", level = "debug", skip(self, params), fields(rql = %rql))]
	pub fn admin(&self, rql: &str, params: impl Into<Params>) -> ExecutionResult {
		self.engine.admin_as(self.identity, rql, params.into())
	}

	#[instrument(name = "queue::claim_wait", level = "debug", skip(self), fields(queue = %queue, worker = %worker))]
	pub fn claim_wait(
		&self,
		queue: &str,
		worker: &str,
		count_max: ClaimCount,
		lease_ttl: Duration,
		wait_for: Duration,
	) -> ExecutionResult {
		let params = claim_params(queue, worker, count_max, lease_ttl);

		let first_params = params.clone();
		let result = self.command(CLAIM_RQL, first_params);
		if !wait_for.is_positive() || result.error.is_some() || claimed_any(&result) {
			return result;
		}

		let Some(queue_id) = find_queue_id(&self.engine, self.identity, queue) else {
			return result;
		};
		let registry = self.engine.queue_wake();
		let clock = self.engine.clock();
		let deadline = deadline_after(clock, wait_for);
		let wait = ClaimWait {
			session: self,
			registry,
			queue: queue_id,
			params,
			deadline,
		};
		wait_for_claim(&wait)
	}
}

pub struct AsyncSession {
	engine: StandardEngine,
	identity: IdentityId,
	authenticated: bool,
	token: Option<String>,
}

impl AsyncSession {
	pub fn from_token_with_value(engine: StandardEngine, info: &Token) -> Self {
		Self {
			engine,
			identity: info.identity,
			authenticated: true,
			token: Some(info.token.clone()),
		}
	}

	pub fn trusted(engine: StandardEngine, identity: IdentityId) -> Self {
		Self {
			engine,
			identity,
			authenticated: false,
			token: None,
		}
	}

	pub fn anonymous(engine: StandardEngine) -> Self {
		let identity = IdentityId::anonymous();
		Self::trusted(engine, identity)
	}

	#[inline]
	pub fn identity(&self) -> IdentityId {
		self.identity
	}

	#[inline]
	pub fn token(&self) -> Option<&str> {
		self.token.as_deref()
	}

	#[inline]
	pub fn is_authenticated(&self) -> bool {
		self.authenticated
	}

	#[instrument(name = "async_session::query", level = "debug", skip(self, params), fields(rql = %rql))]
	pub async fn query(&self, rql: &str, params: impl Into<Params>) -> ExecutionResult {
		let run = self.engine.begin_query_run(self.identity, rql, params.into());
		run_async(&self.engine, run).await
	}

	#[instrument(name = "async_session::command", level = "debug", skip(self, params), fields(rql = %rql))]
	pub async fn command(&self, rql: &str, params: impl Into<Params>) -> ExecutionResult {
		let params = params.into();
		retry_async(&self.engine, rql, || self.engine.begin_command_run(self.identity, rql, params.clone()))
			.await
	}

	#[instrument(name = "async_session::admin", level = "debug", skip(self, params), fields(rql = %rql))]
	pub async fn admin(&self, rql: &str, params: impl Into<Params>) -> ExecutionResult {
		let params = params.into();
		retry_async(&self.engine, rql, || self.engine.begin_admin_run(self.identity, rql, params.clone())).await
	}
}

async fn retry_async(engine: &StandardEngine, rql: &str, mut begin: impl FnMut() -> QueryRun) -> ExecutionResult {
	let strategy = RetryStrategy::default();
	let mut attempt = 0;
	loop {
		let result = run_async(engine, begin()).await;
		if !result.error.as_ref().is_some_and(|error| strategy.is_retryable(error)) {
			return result;
		}
		let Some(delay) = strategy.after_conflict(attempt, engine.rng(), rql) else {
			return result;
		};
		if !delay.is_zero() {
			let slept = match engine.services().sleeper.sleep(delay.to_std()) {
				Ok(sleep) => sleep.await,
				Err(refused) => Err(refused),
			};
			if let Err(TaskError::Shutdown) = slept {
				return ExecutionResult::from_error(ValueError(Box::new(shutdown("timer scheduler"))));
			}
		}
		attempt += 1;
	}
}

async fn run_async(engine: &StandardEngine, mut run: QueryRun) -> ExecutionResult {
	loop {
		match run.step() {
			Step::Wait(_) => serve(engine, &mut run).await,
			Step::Done(result) => return result,
		}
	}
}

#[cfg(feature = "column")]
async fn serve(engine: &StandardEngine, run: &mut QueryRun) {
	let requests = run.requests();
	if requests.is_empty() {
		return YieldOnce::default().await;
	}
	let reads = PoolReads::spawn(&engine.spawner().pools(), requests);
	for (id, read) in reads.await {
		run.complete(id, read);
	}
}

#[cfg(not(feature = "column"))]
async fn serve(_engine: &StandardEngine, _run: &mut QueryRun) {
	YieldOnce::default().await
}

#[derive(Default)]
struct YieldOnce {
	yielded: bool,
}

impl Future for YieldOnce {
	type Output = ();

	fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
		if self.yielded {
			return Poll::Ready(());
		}
		self.yielded = true;
		cx.waker().wake_by_ref();
		Poll::Pending
	}
}

struct ClaimWait<'a> {
	session: &'a Session,
	registry: QueueWakeRegistry,
	queue: QueueId,
	params: Params,
	deadline: Instant,
}

impl ClaimWait<'_> {
	fn park(&self) -> ParkGuard<'_> {
		let waiter = self.waiter();
		ParkGuard::park(&self.registry, self.queue, waiter)
	}

	fn waiter(&self) -> Arc<WaiterHandle> {
		Arc::new(WaiterHandle::on_clock(self.session.engine.clock().clone()))
	}

	fn claim(&self) -> ExecutionResult {
		self.session.command(CLAIM_RQL, self.params.clone())
	}

	fn remaining(&self) -> Option<Duration> {
		let clock = self.session.engine.clock();
		let now = clock.instant();
		remaining_budget(&now, &self.deadline)
	}
}

struct ParkGuard<'a> {
	registry: &'a QueueWakeRegistry,
	queue: QueueId,
	waiter: Arc<WaiterHandle>,
}

impl<'a> ParkGuard<'a> {
	fn park(registry: &'a QueueWakeRegistry, queue: QueueId, waiter: Arc<WaiterHandle>) -> Self {
		registry.register(queue, waiter.clone());
		Self {
			registry,
			queue,
			waiter,
		}
	}

	fn wait(&self, timeout: Duration) {
		self.waiter.wait_timeout(timeout);
	}

	fn forward_if_consumed(&self) {
		if self.waiter.wait_timeout(Duration::zero()) {
			self.registry.nudge(self.queue, 1);
		}
	}
}

impl Drop for ParkGuard<'_> {
	fn drop(&mut self) {
		self.registry.deregister(self.queue, &self.waiter);
	}
}

fn wait_for_claim(wait: &ClaimWait<'_>) -> ExecutionResult {
	loop {
		let guard = wait.park();

		let result = wait.claim();
		if result.error.is_some() || claimed_any(&result) {
			guard.forward_if_consumed();
			return result;
		}

		let Some(remaining) = wait.remaining() else {
			return result;
		};
		guard.wait(remaining);
	}
}

fn deadline_after(clock: &Clock, wait_for: Duration) -> Instant {
	clock.instant() + wait_for
}

fn claim_params(queue: &str, worker: &str, count_max: ClaimCount, lease_ttl: Duration) -> Params {
	Params::Named(Arc::new(HashMap::from_iter([
		("worker".to_string(), Value::Utf8(worker.to_string())),
		("queue".to_string(), Value::Utf8(queue.to_string())),
		("max_n".to_string(), Value::Uint32(count_max.count())),
		("lease_ttl".to_string(), Value::Duration(lease_ttl)),
	])))
}

fn claimed_any(result: &ExecutionResult) -> bool {
	result.result_sets.iter().any(|result_set| result_set.row_count() > 0)
}

fn remaining_budget(now: &Instant, deadline: &Instant) -> Option<Duration> {
	if now >= deadline {
		return None;
	}
	Duration::from_nanoseconds(deadline.duration_since(now).as_nanos().min(i64::MAX as u128) as i64).ok()
}

#[cfg(test)]
mod tests;
