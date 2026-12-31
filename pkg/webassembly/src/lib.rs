// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![allow(clippy::tabs_in_doc_comments)]

use std::{collections::HashMap, fmt::Write, thread};

use js_sys::Reflect;
use reifydb_auth::service::{AuthResponse, AuthService};
use reifydb_codec::result_set::ResultSet;
use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{commit::position::FlowCaughtUpPosition, common::CommitVersion};
use reifydb_runtime::{
	Runtime,
	context::clock::{Clock, MockClock},
	shutdown::Shutdown,
};
use reifydb_sub_api::subsystem::Subsystem;
use reifydb_sub_flow::subsystem::FlowSubsystem;
use reifydb_value::params::Params;
use wasm_bindgen::prelude::*;
use web_sys::console;

mod build;

use build::WasmRuntimeConfig;
mod error;
mod session;
mod utils;

pub use error::JsError;
use reifydb_codec::{
	json::{fixture::result_sets_from_fixture_json, from::result_sets_from_json, to::result_sets_to_json},
	result_set::{
		decode::decode_result_sets, encode::encode_result_sets, format::Encoding, options::EncodeOptions,
	},
};

use crate::session::WasmSession;

const TESTING_SEED_ERROR: &str =
	"testing options need seed as a whole number from 0 to 2^53-1, or a bigint from 0 to 2^64-1";
const ADVANCE_CLOCK_MILLIS_ERROR: &str = "advance clock needs millis as a whole number from 0 to 2^53-1";
const ADVANCE_CLOCK_REAL_ERROR: &str = "advance clock needs a testing database, this one runs on the real clock";

#[wasm_bindgen(js_name = encode_rbcf)]
pub fn encode_rbcf(result_sets_json: &str, forced_encoding: Option<String>) -> Result<Vec<u8>, JsValue> {
	let result_sets = result_sets_from_json(result_sets_json).map_err(|e| JsError::from_error(&e))?;
	encode_rbcf_result_sets(result_sets, forced_encoding)
}

/// Encodes result sets written in the notation the conformance corpus uses, where a column type carries
/// `ValueType`'s serde rendering instead of the wire's type descriptor. The corpus pins RBCF, so it
/// must not have to be rewritten whenever the JSON wire changes how it renders a type;
/// `encode_rbcf` reads the wire's own rendering.
#[wasm_bindgen(js_name = encode_rbcf_fixture)]
pub fn encode_rbcf_fixture(result_sets_json: &str, forced_encoding: Option<String>) -> Result<Vec<u8>, JsValue> {
	let result_sets = result_sets_from_fixture_json(result_sets_json).map_err(|e| JsError::from_error(&e))?;
	encode_rbcf_result_sets(result_sets, forced_encoding)
}

fn encode_rbcf_result_sets(result_sets: Vec<ResultSet>, forced_encoding: Option<String>) -> Result<Vec<u8>, JsValue> {
	let mut options = EncodeOptions::default();
	if let Some(enc_str) = forced_encoding {
		let enc = match enc_str.to_lowercase().as_str() {
			"plain" => Encoding::Plain,
			"dict" => Encoding::Dict,
			"rle" => Encoding::Rle,
			"delta" => Encoding::Delta,
			"deltarle" | "delta_rle" => Encoding::DeltaRle,
			_ => return Err(JsError::from_message(&format!("unknown encoding: {}", enc_str))),
		};
		options.force_encoding = Some(enc);
	}
	let bytes = encode_result_sets(&result_sets, &options).map_err(|e| JsError::from_error(&e))?;
	Ok(bytes)
}

#[wasm_bindgen(js_name = decode_rbcf)]
pub fn decode_rbcf(bytes: &[u8]) -> Result<String, JsValue> {
	let result_sets = decode_result_sets(bytes).map_err(|e| JsError::from_error(&e))?;
	let json = result_sets_to_json(&result_sets).map_err(|e| JsError::from_message(&e.to_string()))?;
	Ok(json)
}

#[wasm_bindgen]
pub struct LoginResult {
	token: String,
	identity: String,
}

#[wasm_bindgen]
impl LoginResult {
	#[wasm_bindgen(getter)]
	pub fn token(&self) -> String {
		self.token.clone()
	}

	#[wasm_bindgen(getter)]
	pub fn identity(&self) -> String {
		self.identity.clone()
	}
}

fn console_log(msg: &str) {
	console::log_1(&msg.into());
}

fn testing_seed(options: &JsValue) -> Result<u64, JsValue> {
	let seed = Reflect::get(options, &JsValue::from_str("seed"))?;
	if seed.is_bigint() {
		return u64::try_from(seed).map_err(|_| JsValue::from_str(TESTING_SEED_ERROR));
	}
	seed.as_f64().and_then(whole_number).ok_or_else(|| JsValue::from_str(TESTING_SEED_ERROR))
}

fn whole_number(value: f64) -> Option<u64> {
	(value.fract() == 0.0 && (0.0..=9_007_199_254_740_991.0).contains(&value)).then_some(value as u64)
}

#[wasm_bindgen]
pub struct WasmDB {
	inner: StandardEngine,
	flow_subsystem: FlowSubsystem,
	lifecycle_subsystem: Box<dyn Subsystem>,
	auth_service: AuthService,
	session: WasmSession,
	_runtime: Runtime,
}

#[wasm_bindgen]
impl WasmDB {
	#[wasm_bindgen(constructor)]
	pub fn new() -> Result<WasmDB, JsValue> {
		Self::build(WasmRuntimeConfig::default())
	}

	pub fn testing(options: &JsValue) -> Result<WasmDB, JsValue> {
		Self::build(
			WasmRuntimeConfig::default()
				.seeded(testing_seed(options)?)
				.clock(Clock::Mock(MockClock::from_millis(0))),
		)
	}

	#[wasm_bindgen(js_name = advanceClock)]
	pub fn advance_clock(&self, millis: f64) -> Result<(), JsValue> {
		let millis = whole_number(millis).ok_or_else(|| JsValue::from_str(ADVANCE_CLOCK_MILLIS_ERROR))?;
		match self._runtime.clock() {
			Clock::Mock(mock) => {
				mock.advance_millis(millis);
				Ok(())
			}
			Clock::Real => Err(JsValue::from_str(ADVANCE_CLOCK_REAL_ERROR)),
		}
	}

	#[wasm_bindgen]
	pub fn query(&self, rql: &str) -> Result<JsValue, JsValue> {
		let identity = self.session.current_identity();
		let params = Params::None;

		let result =
			self.inner.query_as(identity, rql, params).check().map_err(|e| JsError::from_diagnostic(&e))?;

		utils::result_sets_to_js(&result)
	}

	#[wasm_bindgen]
	pub fn admin(&self, rql: &str) -> Result<JsValue, JsValue> {
		let identity = self.session.current_identity();
		let params = Params::None;

		let result =
			self.inner.admin_as(identity, rql, params).check().map_err(|e| JsError::from_diagnostic(&e))?;

		utils::result_sets_to_js(&result)
	}

	#[wasm_bindgen]
	pub fn command(&self, rql: &str) -> Result<JsValue, JsValue> {
		let identity = self.session.current_identity();
		let params = Params::None;

		let result = self
			.inner
			.command_as(identity, rql, params)
			.check()
			.map_err(|e| JsError::from_diagnostic(&e))?;

		utils::result_sets_to_js(&result)
	}

	#[wasm_bindgen(js_name = queryWithParams)]
	pub fn query_with_params(&self, rql: &str, params_js: JsValue) -> Result<JsValue, JsValue> {
		let identity = self.session.current_identity();

		let params = utils::parse_params(params_js)?;

		let result =
			self.inner.query_as(identity, rql, params).check().map_err(|e| JsError::from_diagnostic(&e))?;

		utils::result_sets_to_js(&result)
	}

	#[wasm_bindgen(js_name = adminWithParams)]
	pub fn admin_with_params(&self, rql: &str, params_js: JsValue) -> Result<JsValue, JsValue> {
		let identity = self.session.current_identity();

		let params = utils::parse_params(params_js)?;

		let result =
			self.inner.admin_as(identity, rql, params).check().map_err(|e| JsError::from_diagnostic(&e))?;

		utils::result_sets_to_js(&result)
	}

	#[wasm_bindgen(js_name = commandWithParams)]
	pub fn command_with_params(&self, rql: &str, params_js: JsValue) -> Result<JsValue, JsValue> {
		let identity = self.session.current_identity();

		let params = utils::parse_params(params_js)?;

		let result = self
			.inner
			.command_as(identity, rql, params)
			.check()
			.map_err(|e| JsError::from_diagnostic(&e))?;

		utils::result_sets_to_js(&result)
	}

	#[wasm_bindgen(js_name = commandText)]
	pub fn command_text(&self, rql: &str) -> Result<String, JsValue> {
		let result = self
			.inner
			.command_as(self.session.current_identity(), rql, Params::None)
			.check()
			.map_err(|e| JsError::from_diagnostic(&e))?;
		let mut output = String::new();
		for result_set in result.iter() {
			writeln!(output, "{}", result_set).map_err(|e| JsError::from_message(&e.to_string()))?;
		}
		Ok(output)
	}

	#[wasm_bindgen(js_name = adminText)]
	pub fn admin_text(&self, rql: &str) -> Result<String, JsValue> {
		let result = self
			.inner
			.admin_as(self.session.current_identity(), rql, Params::None)
			.check()
			.map_err(|e| JsError::from_diagnostic(&e))?;
		let mut output = String::new();
		for result_set in result.iter() {
			writeln!(output, "{}", result_set).map_err(|e| JsError::from_message(&e.to_string()))?;
		}
		Ok(output)
	}

	#[wasm_bindgen(js_name = currentVersion)]
	pub fn current_version(&self) -> Result<u64, JsValue> {
		let version = self.inner.current_version().map_err(|e| JsError::from_error(&e))?;
		Ok(version.0)
	}

	#[wasm_bindgen(js_name = flowsCaughtUpStep)]
	pub fn flows_caught_up_step(&self, target: u64) -> Result<bool, JsValue> {
		let Some(caught_up) = self.inner.ioc().try_resolve::<FlowCaughtUpPosition>() else {
			return Err(JsError::from_message("flow caught-up position not registered"));
		};
		caught_up.reached(CommitVersion(target)).map_err(|e| JsError::from_error(&e))
	}

	#[wasm_bindgen(js_name = queryText)]
	pub fn query_text(&self, rql: &str) -> Result<String, JsValue> {
		let result = self
			.inner
			.query_as(self.session.current_identity(), rql, Params::None)
			.check()
			.map_err(|e| JsError::from_diagnostic(&e))?;
		let mut output = String::new();
		for result_set in result.iter() {
			writeln!(output, "{}", result_set).map_err(|e| JsError::from_message(&e.to_string()))?;
		}
		Ok(output)
	}

	#[wasm_bindgen(js_name = loginWithPassword)]
	pub fn login_with_password(&self, identifier: &str, password: &str) -> Result<LoginResult, JsValue> {
		let mut credentials = HashMap::new();
		credentials.insert("identifier".to_string(), identifier.to_string());
		credentials.insert("password".to_string(), password.to_string());

		let response =
			self.auth_service.authenticate("password", credentials).map_err(|e| JsError::from_error(&e))?;

		self.handle_auth_response(response)
	}

	#[wasm_bindgen(js_name = loginWithToken)]
	pub fn login_with_token(&self, token: &str) -> Result<LoginResult, JsValue> {
		let mut credentials = HashMap::new();
		credentials.insert("token".to_string(), token.to_string());

		let response =
			self.auth_service.authenticate("token", credentials).map_err(|e| JsError::from_error(&e))?;

		self.handle_auth_response(response)
	}

	#[wasm_bindgen]
	pub fn logout(&self) -> Result<(), JsValue> {
		let token = self.session.take_token();
		match token {
			Some(t) => {
				let revoked = self.auth_service.end_session(&t);
				self.session.clear();
				match revoked {
					Ok(true) => Ok(()),
					Ok(false) => Err(JsError::from_message("Failed to revoke session token")),
					Err(e) => Err(JsError::from_error(&e)),
				}
			}
			None => Ok(()),
		}
	}
}

impl WasmDB {
	fn handle_auth_response(&self, response: AuthResponse) -> Result<LoginResult, JsValue> {
		match response {
			AuthResponse::Authenticated {
				identity,
				token,
			} => {
				self.session.set(identity, token.clone());
				Ok(LoginResult {
					token,
					identity: identity.to_string(),
				})
			}
			AuthResponse::Failed {
				reason,
			} => Err(JsError::from_message(&format!("Authentication failed: {}", reason))),
			AuthResponse::MethodNotEnabled {
				method,
			} => Err(JsError::from_message(&format!("Authentication method '{}' is not enabled", method))),
			AuthResponse::Challenge {
				..
			} => Err(JsError::from_message(
				"Challenge-response authentication is not supported in WASM mode",
			)),
		}
	}
}

impl Drop for WasmDB {
	fn drop(&mut self) {
		if let Err(err) = self.lifecycle_subsystem.shutdown().and_then(|_| self.flow_subsystem.shutdown()) {
			if thread::panicking() {
				eprintln!("wasm database shutdown failed during unwind: {err}");
			} else {
				panic!("wasm database shutdown failed: {err}");
			}
		}
	}
}

impl Default for WasmDB {
	fn default() -> Self {
		Self::new().expect("Failed to create WasmDB")
	}
}
