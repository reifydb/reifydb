// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	json::{excerpt, from::result_sets_from_envelope},
	result_set::ResultSet,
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

fn envelope_result_sets(body: JsonValue) -> Result<Vec<ResultSet>, ValueError> {
	result_sets_from_envelope(body)
		.map_err(|error| ClientError::Decode(format!("failed to decode results envelope: {error}")).into())
}

pub fn parse_admin_response(response: Response) -> Result<AdminResult, ValueError> {
	match response.payload {
		ResponsePayload::Admin(admin_response) => Ok(AdminResult {
			result_sets: envelope_result_sets(admin_response.body)?,
			meta: admin_response.meta,
		}),
		ResponsePayload::Command(cmd_response) => Ok(AdminResult {
			result_sets: envelope_result_sets(cmd_response.body)?,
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
			result_sets: envelope_result_sets(cmd_response.body)?,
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
			let result_sets = envelope_result_sets(query_response.body)?;
			Ok(QueryResult {
				result_sets,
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
			result_sets: envelope_result_sets(call_response.body)?,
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
