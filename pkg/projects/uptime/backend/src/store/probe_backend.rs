// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{ResultSet, value::params::Params};

use crate::{error::ApiError, store::ProbeBackend};

impl ProbeBackend {
	pub async fn query(&self, rql: &str, params: Params) -> Result<Vec<ResultSet>, ApiError> {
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
						None => Ok(r.result_sets),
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

	pub async fn command(&self, rql: &str, params: Params) -> Result<Vec<ResultSet>, ApiError> {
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
						None => Ok(r.result_sets),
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
