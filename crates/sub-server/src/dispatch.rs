// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_single_threaded))]
pub use host::{Measured, dispatch, dispatch_ephemeral_subscribe, dispatch_with};

#[cfg(not(reifydb_single_threaded))]
mod host {
	use std::sync::Arc;

	use reifydb_codec::result_set::ResultSet;
	use reifydb_core::actors::server::{
		ServerEphemeralSubscribeResponse, ServerMessage, ServerResponse, Unclaimed, build_server_message,
	};
	use reifydb_model::{
		interface::catalog::ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome},
		metrics::execution::ExecutionMetrics,
	};
	use reifydb_runtime::{
		actor::{
			mailbox::AskError,
			reply::{Reply, reply_channel},
		},
		context::clock::Instant,
	};
	use reifydb_value::{
		error::{IntoDiagnostic, TypeError},
		value::duration::Duration,
	};
	use tracing::instrument;

	use crate::{
		actor::ServerActorHandle,
		execute::ExecuteError,
		interceptor::{RequestContext, ResponseContext},
		rql_length::RqlLength,
		state::AppState,
	};

	pub struct Measured<R> {
		pub result: R,
		pub metrics: ExecutionMetrics,
		pub rows: usize,
	}

	pub async fn dispatch_with<M, R, H>(
		state: &AppState,
		mut ctx: RequestContext,
		send: impl FnOnce(&RequestContext, Reply<M>) -> Result<H, ExecuteError>,
		finish: impl FnOnce(M, Instant) -> Result<Measured<R>, ExecuteError>,
	) -> Result<Measured<R>, ExecuteError> {
		run_pre_execute(state, &mut ctx).await?;
		let start = state.clock().instant();
		let (reply, receiver) = reply_channel();
		let _handle = send(&ctx, reply)?;
		let response = receiver.recv_within(state.query_timeout().to_std()).await.map_err(unanswered)?;
		let measured = finish(response, start)?;
		run_post_execute(state, &ctx, &measured.metrics, measured.rows).await;
		Ok(measured)
	}

	#[instrument(name = "dispatch::request", level = "debug", skip_all, fields(op = ?ctx.operation))]
	pub async fn dispatch(
		state: &AppState,
		ctx: RequestContext,
	) -> Result<(Vec<ResultSet>, ExecutionMetrics), ExecuteError> {
		RqlLength::of([ctx.rql.as_str()]).check()?;
		let send = |ctx: &RequestContext, reply| {
			let msg = build_server_message(
				ctx.operation,
				ctx.identity,
				ctx.rql.clone(),
				ctx.params.clone(),
				reply,
			);
			send_to_server_actor(state, msg)
		};
		let finish = |response, start| {
			let (result_sets, metrics) = finalize_dispatch_metrics(response, start)?;
			Ok(Measured {
				rows: result_sets.len(),
				result: result_sets,
				metrics,
			})
		};
		let measured = dispatch_with(state, ctx, send, finish).await?;
		Ok((measured.result, measured.metrics))
	}

	#[instrument(name = "dispatch::ephemeral_subscribe", level = "debug", skip_all, fields(op = ?ctx.operation))]
	pub async fn dispatch_ephemeral_subscribe(
		state: &AppState,
		ctx: RequestContext,
		options: EphemeralSubscribeOptions,
	) -> Result<EphemeralSubscribeOutcome, ExecuteError> {
		let send = |ctx: &RequestContext, reply| {
			let msg = ServerMessage::EphemeralSubscribe {
				identity: ctx.identity,
				rql: ctx.rql.clone(),
				params: ctx.params.clone(),
				options,
				reply,
			};
			send_to_server_actor(state, msg)
		};
		let finish = |response, start| {
			let (outcome, metrics) = finalize_ephemeral_subscribe_metrics(response, start)?;
			Ok(Measured {
				result: outcome,
				metrics,
				rows: 0,
			})
		};
		Ok(dispatch_with(state, ctx, send, finish).await?.result.claim())
	}

	#[inline]
	async fn run_pre_execute(state: &AppState, ctx: &mut RequestContext) -> Result<(), ExecuteError> {
		if !state.request_interceptors().is_empty() {
			state.request_interceptors().pre_execute(ctx).await?;
		}
		Ok(())
	}

	#[inline]
	async fn run_post_execute(
		state: &AppState,
		ctx: &RequestContext,
		metrics: &ExecutionMetrics,
		result_set_count: usize,
	) {
		if state.request_interceptors().is_empty() {
			return;
		}
		let response_ctx = ResponseContext {
			identity: ctx.identity,
			operation: ctx.operation,
			rql: ctx.rql.clone(),
			params: ctx.params.clone(),
			metadata: ctx.metadata.clone(),
			metrics: metrics.clone(),
			result: Ok(result_set_count),
		};
		state.request_interceptors().post_execute(&response_ctx).await;
	}

	fn send_to_server_actor(state: &AppState, msg: ServerMessage) -> Result<ServerActorHandle, ExecuteError> {
		let (actor_ref, handle) = state.spawn_server_actor();
		actor_ref.send(msg).ok().ok_or(ExecuteError::Disconnected)?;
		Ok(handle)
	}

	#[inline]
	fn finalize_dispatch_metrics(
		response: ServerResponse,
		start: Instant,
	) -> Result<(Vec<ResultSet>, ExecutionMetrics), ExecuteError> {
		let wall_duration = start.elapsed();
		let (result_sets, compute_duration, mut metrics) = match response {
			ServerResponse::Success {
				result_sets,
				duration,
				metrics,
			} => (result_sets, duration, metrics),
			ServerResponse::EngineError {
				diagnostic,
				rql,
			} => {
				return Err(ExecuteError::Engine {
					diagnostic: Arc::from(diagnostic),
					rql,
				});
			}
		};
		metrics.total =
			Duration::from_nanoseconds(wall_duration.as_nanos() as i64).map_err(|e| duration_error(*e))?;
		metrics.compute = Duration::from_nanoseconds(compute_duration.to_std().as_nanos() as i64)
			.map_err(|e| duration_error(*e))?;
		Ok((result_sets, metrics))
	}

	#[inline]
	fn finalize_ephemeral_subscribe_metrics(
		response: ServerEphemeralSubscribeResponse,
		start: Instant,
	) -> Result<(Unclaimed<EphemeralSubscribeOutcome>, ExecutionMetrics), ExecuteError> {
		let wall_duration = start.elapsed();
		let (outcome, compute_duration) = match response {
			ServerEphemeralSubscribeResponse::EphemeralSubscribed {
				outcome,
				duration,
			} => (outcome, duration),
			ServerEphemeralSubscribeResponse::EngineError {
				diagnostic,
				rql,
			} => {
				return Err(ExecuteError::Engine {
					diagnostic: Arc::from(diagnostic),
					rql,
				});
			}
		};
		let metrics = ExecutionMetrics {
			total: Duration::from_nanoseconds(wall_duration.as_nanos() as i64)
				.map_err(|e| duration_error(*e))?,
			compute: Duration::from_nanoseconds(compute_duration.to_std().as_nanos() as i64)
				.map_err(|e| duration_error(*e))?,
			..Default::default()
		};
		Ok((outcome, metrics))
	}

	fn unanswered(error: AskError) -> ExecuteError {
		match error {
			AskError::TimedOut => ExecuteError::Timeout,
			AskError::SendFailed | AskError::ResponseClosed => ExecuteError::Disconnected,
		}
	}

	fn duration_error(error: TypeError) -> ExecuteError {
		ExecuteError::Engine {
			diagnostic: Arc::from(error.into_diagnostic()),
			rql: String::new(),
		}
	}
}
