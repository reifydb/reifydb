// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde_json::{from_str, value::RawValue};

use crate::{
	request::{GraphqlRequest, is_null, members, text_of},
	response::{GraphqlError, GraphqlResponse, write_error, write_list, write_text},
	ws::close::CloseReason,
};

pub const PROTOCOL: &str = "graphql-transport-ws";

#[derive(Debug)]
pub enum ClientMessage {
	Init {
		token: Option<String>,
	},
	Ping {
		payload: Option<Box<RawValue>>,
	},
	Pong,
	Subscribe {
		id: String,
		request: GraphqlRequest,
	},
	Complete {
		id: String,
	},
}

#[derive(Debug)]
pub enum ServerMessage {
	Ack,
	Pong {
		payload: Option<Box<RawValue>>,
	},
	Next {
		id: String,
		response: GraphqlResponse,
	},
	Error {
		id: String,
		errors: Vec<GraphqlError>,
	},
	Complete {
		id: String,
	},
}

impl ClientMessage {
	pub fn parse(text: &str) -> Result<Self, CloseReason> {
		let raw = from_str::<&RawValue>(text).map_err(|error| not_understood(&error.to_string()))?;
		let members = members(raw).ok_or_else(|| not_understood("the message must be an object"))?;
		let find = |name: &str| members.iter().rev().find(|(own, _)| own == name).map(|(_, value)| *value);
		let kind = find("type").and_then(text_of).ok_or_else(|| not_understood("'type' must be a text"))?;
		let id = || match find("id").and_then(text_of) {
			Some(id) if !id.is_empty() => Ok(id),
			_ => Err(not_understood("'id' must be a text that is not empty")),
		};
		let payload = || match find("payload").filter(|payload| !is_null(payload)) {
			Some(payload) if !payload.get().starts_with('{') => {
				Err(not_understood("'payload' must be an object"))
			}
			payload => Ok(payload),
		};
		match kind.as_str() {
			"connection_init" => Ok(ClientMessage::Init {
				token: payload()?.map(token_of).transpose()?.flatten(),
			}),
			"ping" => Ok(ClientMessage::Ping {
				payload: payload()?.map(ToOwned::to_owned),
			}),
			"pong" => Ok(ClientMessage::Pong),
			"subscribe" => {
				let payload = payload()?.ok_or_else(|| not_understood("'payload' is missing"))?;
				Ok(ClientMessage::Subscribe {
					id: id()?,
					request: GraphqlRequest::from_body(payload.get().as_bytes())
						.map_err(|error| not_understood(&error.to_string()))?,
				})
			}
			"complete" => Ok(ClientMessage::Complete {
				id: id()?,
			}),
			_ => Err(not_understood("the 'type' of the message is unknown")),
		}
	}
}

pub enum Outgoing {
	Message(ServerMessage),
	Close(CloseReason),
}

impl From<ServerMessage> for Outgoing {
	fn from(message: ServerMessage) -> Self {
		Outgoing::Message(message)
	}
}

impl Outgoing {
	pub(crate) fn id(&self) -> Option<&str> {
		match self {
			Outgoing::Message(message) => message.id(),
			Outgoing::Close(_) => None,
		}
	}
}

impl ServerMessage {
	pub(crate) fn id(&self) -> Option<&str> {
		match self {
			ServerMessage::Ack
			| ServerMessage::Pong {
				..
			} => None,
			ServerMessage::Next {
				id,
				..
			}
			| ServerMessage::Error {
				id,
				..
			}
			| ServerMessage::Complete {
				id,
			} => Some(id),
		}
	}

	pub fn to_json(&self) -> String {
		let mut out = String::from("{");
		if let Some(id) = self.id() {
			out.push_str("\"id\":");
			write_text(&mut out, id);
			out.push(',');
		}
		match self {
			ServerMessage::Ack => out.push_str("\"type\":\"connection_ack\""),
			ServerMessage::Pong {
				payload,
			} => {
				out.push_str("\"type\":\"pong\"");
				if let Some(payload) = payload {
					out.push_str(",\"payload\":");
					out.push_str(payload.get());
				}
			}
			ServerMessage::Next {
				response,
				..
			} => {
				out.push_str("\"type\":\"next\",\"payload\":");
				out.push_str(&response.to_json());
			}
			ServerMessage::Error {
				errors,
				..
			} => {
				out.push_str("\"type\":\"error\",\"payload\":");
				write_list(&mut out, errors, write_error);
			}
			ServerMessage::Complete {
				..
			} => out.push_str("\"type\":\"complete\""),
		}
		out.push('}');
		out
	}
}

fn not_understood(reason: &str) -> CloseReason {
	CloseReason::NotUnderstood(reason.to_string())
}

fn token_of(payload: &RawValue) -> Result<Option<String>, CloseReason> {
	let members = members(payload).ok_or_else(|| not_understood("'payload' must be an object"))?;
	match members.into_iter().rev().find(|(name, _)| name == "token") {
		Some((_, token)) if !is_null(token) => {
			text_of(token).map(Some).ok_or_else(|| not_understood("'token' must be a text"))
		}
		_ => Ok(None),
	}
}
