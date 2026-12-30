// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_auth::{
	error::is_caller_mistake,
	service::{AuthResponse, AuthService},
};
use reifydb_core::actors::server::{
	ServerAuthError, ServerAuthResponse, ServerEphemeralSubscribeResponse, ServerLogoutResponse, ServerMessage,
	ServerResponse, Unclaimed,
};
use reifydb_engine_api::{call::call_rql, engine::StandardEngine};
use reifydb_model::{
	execution::ExecutionResult,
	interface::catalog::{
		ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome},
		id::ephemeral_subscription::EphemeralSubscriptionId,
		procedure::Procedure,
	},
};
use reifydb_runtime::{
	actor::{
		context::Context,
		reply::Reply,
		system::ActorHandle,
		traits::{Actor, Directive},
	},
	context::{clock::Clock, stop::StopSignal},
};
use reifydb_sub_core::cleanup::cleanup_ephemeral_subscription_sync;
use reifydb_value::{
	error::Diagnostic,
	params::Params,
	value::{duration::Duration, identity::IdentityId},
};
#[cfg(not(reifydb_single_threaded))]
use tokio::runtime::Handle;
use tracing::error;

pub struct ServerActor {
	engine: StandardEngine,
	auth_service: AuthService,
	clock: Clock,
}

impl ServerActor {
	pub fn new(engine: StandardEngine, auth_service: AuthService, clock: Clock) -> Self {
		Self {
			engine,
			auth_service,
			clock,
		}
	}

	fn dispatch_execute(
		&self,
		identity: IdentityId,
		rql: String,
		params: Params,
		reply: Reply<ServerResponse>,
		execute: impl Fn(&StandardEngine, IdentityId, &str, Params, &StopSignal) -> ExecutionResult,
	) {
		let t = self.clock.instant();
		let result = execute(&self.engine, identity, &rql, params, &reply.stop_signal());
		if let Some(err) = result.error {
			reply.send(ServerResponse::EngineError {
				diagnostic: Box::new(err.diagnostic()),
				rql,
			});
		} else {
			reply.send(ServerResponse::Success {
				result_sets: result.result_sets,
				duration: Duration::from_std(t.elapsed()),
				metrics: result.metrics,
			});
		}
	}

	#[inline]
	fn handle_call(&self, identity: IdentityId, name: String, params: Params, reply: Reply<ServerResponse>) {
		let catalog = self.engine.catalog();
		let cache = catalog.cache();
		let binding = match cache.find_ws_binding_by_name(&name) {
			Some(binding) => binding,
			None => {
				return reply.send(call_error(
					"NOT_FOUND",
					format!("no WS binding named `{}`", name),
					name,
				));
			}
		};
		let procedure = match cache.find_procedure(binding.procedure_id) {
			Some(procedure) => procedure,
			None => {
				return reply.send(call_error(
					"INTERNAL_ERROR",
					"binding references missing procedure".to_string(),
					name,
				));
			}
		};
		let namespace = match cache.find_namespace(binding.namespace) {
			Some(namespace) => namespace,
			None => {
				return reply.send(call_error(
					"INTERNAL_ERROR",
					"binding references missing namespace".to_string(),
					name,
				));
			}
		};
		if let Err(diagnostic) = validate_call_params(&procedure, &params) {
			return reply.send(ServerResponse::EngineError {
				diagnostic,
				rql: name,
			});
		}
		let rql = match call_rql(&format!("{}::{}", namespace.name(), procedure.name()), 0) {
			Ok(rql) => rql,
			Err(err) => {
				return reply.send(ServerResponse::EngineError {
					diagnostic: Box::new(err.diagnostic()),
					rql: name,
				});
			}
		};
		self.dispatch_execute(identity, rql, params, reply, StandardEngine::command_until);
	}

	#[inline]
	fn handle_ephemeral_subscribe(
		&self,
		identity: IdentityId,
		rql: String,
		params: Params,
		options: EphemeralSubscribeOptions,
		reply: Reply<ServerEphemeralSubscribeResponse>,
	) {
		let t = self.clock.instant();
		match self.engine.ephemeral_subscribe_until(identity, &rql, params, options, &reply.stop_signal()) {
			Err(err) => reply.send(ServerEphemeralSubscribeResponse::EngineError {
				diagnostic: Box::new(err.diagnostic()),
				rql,
			}),
			Ok(outcome) => reply.send(ServerEphemeralSubscribeResponse::EphemeralSubscribed {
				outcome: self.unclaimed(outcome),
				duration: Duration::from_std(t.elapsed()),
			}),
		}
	}

	fn unclaimed(&self, outcome: EphemeralSubscribeOutcome) -> Unclaimed<EphemeralSubscribeOutcome> {
		let engine = self.engine.clone();
		Unclaimed::new(outcome, move |outcome| {
			if let EphemeralSubscribeOutcome::Local {
				id,
			} = outcome
			{
				unregister_unclaimed(engine, id);
			}
		})
	}

	#[inline]
	fn handle_authenticate(
		&self,
		caller: IdentityId,
		method: String,
		credentials: HashMap<String, String>,
		reply: Reply<ServerAuthResponse>,
	) {
		match self.auth_service.authenticate_as(caller, &method, credentials) {
			Ok(AuthResponse::Authenticated {
				identity,
				token,
			}) => reply.send(ServerAuthResponse::Authenticated {
				identity,
				token,
			}),
			Ok(AuthResponse::Challenge {
				challenge_id,
				payload,
			}) => reply.send(ServerAuthResponse::Challenge {
				challenge_id,
				payload,
			}),
			Ok(AuthResponse::Failed {
				reason,
			}) => reply.send(ServerAuthResponse::Failed {
				reason,
			}),
			Ok(AuthResponse::MethodNotEnabled {
				method,
			}) => reply.send(ServerAuthResponse::MethodNotEnabled {
				method,
			}),
			Err(e) if is_caller_mistake(&e) => reply.send(ServerAuthResponse::Error(ServerAuthError {
				reason: e.diagnostic().message,
				is_caller_mistake: true,
			})),
			Err(e) => reply.send(ServerAuthResponse::Error(ServerAuthError {
				reason: e.to_string(),
				is_caller_mistake: false,
			})),
		}
	}

	#[inline]
	fn handle_logout(&self, token: String, reply: Reply<ServerLogoutResponse>) {
		match self.auth_service.end_session(&token) {
			Ok(true) => reply.send(ServerLogoutResponse::Ok),
			Ok(false) => reply.send(ServerLogoutResponse::InvalidToken),
			Err(e) => {
				error!("logout could not revoke the session token: {e}");
				reply.send(ServerLogoutResponse::Error(e.to_string()));
			}
		}
	}
}

fn unregister_unclaimed(engine: StandardEngine, id: EphemeralSubscriptionId) {
	let unregister = move || {
		cleanup_ephemeral_subscription_sync(&engine, id)
			.expect("a subscription that nobody claimed must be unregistered")
	};
	#[cfg(not(reifydb_single_threaded))]
	if let Ok(handle) = Handle::try_current() {
		handle.spawn_blocking(unregister);
		return;
	}
	unregister()
}

impl Actor for ServerActor {
	type State = ();
	type Message = ServerMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut (), msg: ServerMessage, _ctx: &Context<ServerMessage>) -> Directive {
		match msg {
			ServerMessage::Query {
				identity,
				rql,
				params,
				reply,
			} => {
				self.dispatch_execute(identity, rql, params, reply, StandardEngine::query_until);
			}
			ServerMessage::Command {
				identity,
				rql,
				params,
				reply,
			} => {
				self.dispatch_execute(identity, rql, params, reply, StandardEngine::command_until);
			}
			ServerMessage::Call {
				identity,
				name,
				params,
				reply,
			} => {
				self.handle_call(identity, name, params, reply);
			}
			ServerMessage::Admin {
				identity,
				rql,
				params,
				reply,
			} => {
				self.dispatch_execute(identity, rql, params, reply, StandardEngine::admin_until);
			}
			ServerMessage::EphemeralSubscribe {
				identity,
				rql,
				params,
				options,
				reply,
			} => {
				self.handle_ephemeral_subscribe(identity, rql, params, options, reply);
			}
			ServerMessage::Authenticate {
				caller,
				method,
				credentials,
				reply,
			} => {
				self.handle_authenticate(caller, method, credentials, reply);
			}
			ServerMessage::Logout {
				token,
				reply,
			} => {
				self.handle_logout(token, reply);
			}
			ServerMessage::Stop => return Directive::Stop,
		}
		Directive::Continue
	}
}

pub struct ServerActorHandle {
	handle: ActorHandle<ServerMessage>,
}

impl ServerActorHandle {
	pub fn new(handle: ActorHandle<ServerMessage>) -> Self {
		Self {
			handle,
		}
	}
}

impl Drop for ServerActorHandle {
	fn drop(&mut self) {
		let _ = self.handle.actor_ref().send(ServerMessage::Stop);
	}
}

fn call_error(code: &str, message: String, rql: String) -> ServerResponse {
	ServerResponse::EngineError {
		diagnostic: call_diagnostic(code, message),
		rql,
	}
}

fn call_diagnostic(code: &str, message: String) -> Box<Diagnostic> {
	Box::new(Diagnostic {
		code: code.to_string(),
		message,
		..Default::default()
	})
}

fn validate_call_params(procedure: &Procedure, params: &Params) -> Result<(), Box<Diagnostic>> {
	match params {
		Params::None => {
			if let Some(p) = procedure.params().first() {
				return Err(call_diagnostic(
					"INVALID_PARAMS",
					format!("missing required parameter `{}`", p.name),
				));
			}
		}
		Params::Named(map) => {
			for key in map.keys() {
				if !procedure.params().iter().any(|p| &p.name == key) {
					return Err(call_diagnostic(
						"INVALID_PARAMS",
						format!("unknown parameter `{}`", key),
					));
				}
			}
			for p in procedure.params() {
				if !map.contains_key(&p.name) {
					return Err(call_diagnostic(
						"INVALID_PARAMS",
						format!("missing required parameter `{}`", p.name),
					));
				}
			}
		}
		Params::Ordinal(_) => {
			return Err(call_diagnostic("INVALID_PARAMS", "Call requires named params".to_string()));
		}
	}
	Ok(())
}
