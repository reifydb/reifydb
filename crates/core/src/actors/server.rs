// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	fmt::{self, Display, Formatter},
};

use reifydb_codec::frame::Frame;
use reifydb_model::{
	interface::catalog::ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome},
	metrics::execution::ExecutionMetrics,
};
use reifydb_runtime::actor::{reply::Reply, system::ActorHandle};
use reifydb_value::{
	error::Diagnostic,
	params::Params,
	value::{duration::Duration, identity::IdentityId},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Operation {
	Query,
	Command,
	Admin,
	EphemeralSubscribe,
}

pub type ServerHandle = ActorHandle<ServerMessage>;

pub enum ServerMessage {
	Query {
		identity: IdentityId,
		rql: String,
		params: Params,
		reply: Reply<ServerResponse>,
	},

	Command {
		identity: IdentityId,
		rql: String,
		params: Params,
		reply: Reply<ServerResponse>,
	},

	Call {
		identity: IdentityId,
		name: String,
		params: Params,
		reply: Reply<ServerResponse>,
	},

	Admin {
		identity: IdentityId,
		rql: String,
		params: Params,
		reply: Reply<ServerResponse>,
	},

	EphemeralSubscribe {
		identity: IdentityId,
		rql: String,
		params: Params,
		options: EphemeralSubscribeOptions,
		reply: Reply<ServerEphemeralSubscribeResponse>,
	},

	Authenticate {
		caller: IdentityId,
		method: String,
		credentials: HashMap<String, String>,
		reply: Reply<ServerAuthResponse>,
	},

	Logout {
		token: String,
		reply: Reply<ServerLogoutResponse>,
	},

	Stop,
}

pub enum ServerResponse {
	Success {
		frames: Vec<Frame>,
		duration: Duration,
		metrics: ExecutionMetrics,
	},

	EngineError {
		diagnostic: Box<Diagnostic>,
		rql: String,
	},
}

pub enum ServerAuthResponse {
	Authenticated {
		identity: IdentityId,
		token: String,
	},

	Challenge {
		challenge_id: String,
		payload: HashMap<String, String>,
	},

	Failed {
		reason: String,
	},

	MethodNotEnabled {
		method: String,
	},

	Error(ServerAuthError),
}

pub struct ServerAuthError {
	pub reason: String,
	pub is_caller_mistake: bool,
}

impl Display for ServerAuthError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		f.write_str(&self.reason)
	}
}

pub fn method_not_enabled_reason(method: &str) -> String {
	format!("authentication method '{}' is not enabled", method)
}

pub enum ServerLogoutResponse {
	Ok,

	InvalidToken,

	Error(String),
}

pub enum ServerEphemeralSubscribeResponse {
	EphemeralSubscribed {
		outcome: EphemeralSubscribeOutcome,
		duration: Duration,
	},

	EngineError {
		diagnostic: Box<Diagnostic>,
		rql: String,
	},
}

pub fn build_server_message(
	operation: Operation,
	identity: IdentityId,
	rql: String,
	params: Params,
	reply: Reply<ServerResponse>,
) -> ServerMessage {
	match operation {
		Operation::Query => ServerMessage::Query {
			identity,
			rql,
			params,
			reply,
		},
		Operation::Command => ServerMessage::Command {
			identity,
			rql,
			params,
			reply,
		},
		Operation::Admin => ServerMessage::Admin {
			identity,
			rql,
			params,
			reply,
		},
		Operation::EphemeralSubscribe => unreachable!("subscribe uses a different dispatch path"),
	}
}
