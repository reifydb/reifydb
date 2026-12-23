// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::future::pending;

use reifydb_sub_server::auth::{AuthError, is_token_revoked};
use reifydb_value::value::uuid::Uuid7;
use tokio::time::{Instant, interval_at};
use tonic::Status;

use crate::{error::SubServerGrpcError, server_state::GrpcServerState};

pub(crate) async fn until_revoked(state: &GrpcServerState, connection_id: Uuid7, token: Option<&str>) {
	let Some(token) = token else {
		return pending().await;
	};
	let period = state.keepalive_interval().to_std();
	let mut checks = interval_at(Instant::now() + period, period);
	loop {
		checks.tick().await;
		let revoked = is_token_revoked(state.auth_service(), Some(token))
			.unwrap_or_else(|e| panic!("gRPC stream {connection_id} could not check its token: {e}"));
		if revoked {
			return;
		}
	}
}

pub(crate) fn revoked_status() -> Status {
	SubServerGrpcError::Unauthenticated(AuthError::InvalidToken).into()
}
