// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	frame::Frame,
	json::{excerpt, from::frames_from_envelope},
};
use reifydb_value::{err, error::ValueError};
use serde_json::Value as JsonValue;

use crate::{AdminResult, CommandResult, QueryResult, Response, ResponsePayload, error::ClientError};

fn unexpected_response(expected: &str, other: ResponsePayload) -> ValueError {
	ClientError::UnexpectedResponse(format!(
		"unexpected response to {expected}: {}",
		excerpt(&format!("{other:?}"))
	))
	.into()
}

fn envelope_frames(body: JsonValue) -> Result<Vec<Frame>, ValueError> {
	frames_from_envelope(body)
		.map_err(|error| ClientError::Decode(format!("failed to decode frames envelope: {error}")).into())
}

pub fn parse_admin_response(response: Response) -> Result<AdminResult, ValueError> {
	match response.payload {
		ResponsePayload::Admin(admin_response) => Ok(AdminResult {
			frames: envelope_frames(admin_response.body)?,
			meta: admin_response.meta,
		}),
		ResponsePayload::Command(cmd_response) => Ok(AdminResult {
			frames: envelope_frames(cmd_response.body)?,
			meta: cmd_response.meta,
		}),
		ResponsePayload::Err(err) => {
			err!(err.diagnostic.value)
		}
		other => Err(unexpected_response("admin", other)),
	}
}

pub fn parse_command_response(response: Response) -> Result<CommandResult, ValueError> {
	match response.payload {
		ResponsePayload::Command(cmd_response) => Ok(CommandResult {
			frames: envelope_frames(cmd_response.body)?,
			meta: cmd_response.meta,
		}),
		ResponsePayload::Err(err) => {
			err!(err.diagnostic.value)
		}
		other => Err(unexpected_response("command", other)),
	}
}

pub fn parse_query_response(response: Response) -> Result<QueryResult, ValueError> {
	match response.payload {
		ResponsePayload::Query(query_response) => {
			let frames = envelope_frames(query_response.body)?;
			Ok(QueryResult {
				frames,
				meta: query_response.meta,
			})
		}
		ResponsePayload::Err(err) => {
			err!(err.diagnostic.value)
		}
		other => Err(unexpected_response("query", other)),
	}
}

pub fn parse_call_response(response: Response) -> Result<CommandResult, ValueError> {
	match response.payload {
		ResponsePayload::Call(call_response) => Ok(CommandResult {
			frames: envelope_frames(call_response.body)?,
			meta: call_response.meta,
		}),
		ResponsePayload::Err(err) => {
			err!(err.diagnostic.value)
		}
		other => Err(unexpected_response("call", other)),
	}
}

#[cfg(test)]
mod tests;
