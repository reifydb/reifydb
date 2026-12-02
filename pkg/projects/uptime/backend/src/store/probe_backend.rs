// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::value::{params::Params, value::frame::frame::Frame};

use crate::{error::ApiError, store::ProbeBackend};

impl ProbeBackend {
	pub async fn query(&self, rql: &str, params: Params) -> Result<Vec<Frame>, ApiError> {
		match self {
			ProbeBackend::Embedded {
				engine,
				identity,
				tokio,
				..
			} => {
				let engine = engine.clone();
				let identity = *identity;
				let rql = rql.to_string();
				tokio.spawn_blocking(move || {
					let r = engine.query_as(identity, &rql, params);
					match r.error {
						Some(e) => Err(e),
						None => Ok(r.frames),
					}
				})
				.await
				.map_err(|e| ApiError::internal("probe query task failed", e))?
				.map_err(ApiError::from)
			}
			ProbeBackend::Remote {
				client,
			} => client.query(rql, Some(params)).await.map_err(ApiError::from),
		}
	}

	pub async fn command(&self, rql: &str, params: Params) -> Result<Vec<Frame>, ApiError> {
		match self {
			ProbeBackend::Embedded {
				engine,
				tokio,
				identity,
			} => {
				let engine = engine.clone();
				let identity = *identity;
				let rql = rql.to_string();
				tokio.spawn_blocking(move || {
					let r = engine.command_as(identity, &rql, params);
					match r.error {
						Some(e) => Err(e),
						None => Ok(r.frames),
					}
				})
				.await
				.map_err(|e| ApiError::internal("probe command task failed", e))?
				.map_err(ApiError::from)
			}
			ProbeBackend::Remote {
				client,
			} => client.command(rql, Some(params)).await.map_err(ApiError::from),
		}
	}
}
