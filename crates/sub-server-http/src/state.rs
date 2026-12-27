// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Deref;

use axum::extract::FromRef;
use reifydb_sub_server::state::AppState;

#[derive(Clone)]
pub struct HttpServerState {
	state: AppState,
}

impl HttpServerState {
	pub fn new(state: AppState) -> Self {
		Self {
			state,
		}
	}

	pub fn state(&self) -> &AppState {
		&self.state
	}
}

impl FromRef<HttpServerState> for AppState {
	fn from_ref(state: &HttpServerState) -> Self {
		state.state.clone()
	}
}

impl Deref for HttpServerState {
	type Target = AppState;

	fn deref(&self) -> &Self::Target {
		&self.state
	}
}
