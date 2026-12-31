// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB
use std::collections::HashMap;

use reifydb_codec::{
	json::{excerpt, types::ResponseResultSet},
	result_set::{ResultSet, decode::decode_result_sets},
};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::{Fragment, sources::WithSources},
	params::Params,
	value::{duration::Duration, temporal::parse::duration::parse_duration},
};
use reqwest::{
	Client as ReqwestClient, Error as ReqwestError,
	header::{HeaderMap, HeaderValue},
};
use serde::{Deserialize, Serialize};
use serde_json::{from_str, json};

use crate::{
	AdminRequest, AdminResponse, AdminResult, CommandRequest, CommandResponse, CommandResult, ErrResponse,
	LoginResult, QueryRequest, QueryResponse, QueryResult, QueueClaimRequest, Response, ResponseMeta,
	ResponsePayload, WireFormat,
	error::ClientError,
	params_to_wire,
	session::{parse_admin_response, parse_command_response, parse_query_response},
};

#[derive(Debug, Deserialize)]
struct HttpResultSetResponse {
	#[serde(rename = "results")]
	result_sets: Vec<ResponseResultSet>,
}

impl HttpResultSetResponse {
	fn into_admin(self, meta: Option<ResponseMeta>) -> AdminResponse {
		AdminResponse {
			content_type: "application/vnd.reifydb.results".to_string(),
			body: json!({ "results": self.result_sets }),
			meta,
		}
	}

	fn into_command(self, meta: Option<ResponseMeta>) -> CommandResponse {
		CommandResponse {
			content_type: "application/vnd.reifydb.results".to_string(),
			body: json!({ "results": self.result_sets }),
			meta,
		}
	}

	fn into_query(self, meta: Option<ResponseMeta>) -> QueryResponse {
		QueryResponse {
			content_type: "application/vnd.reifydb.results".to_string(),
			body: json!({ "results": self.result_sets }),
			meta,
		}
	}
}

fn extract_meta(headers: &HeaderMap) -> Result<Option<ResponseMeta>, ValueError> {
	let fingerprint = headers.get("x-fingerprint").and_then(|v| v.to_str().ok());
	let duration = headers.get("x-duration").and_then(|v| v.to_str().ok());
	let (Some(fingerprint), Some(duration)) = (fingerprint, duration) else {
		return Ok(None);
	};
	Ok(Some(ResponseMeta {
		fingerprint: fingerprint.to_string(),
		duration: duration.to_string(),
		commit_version: headers
			.get("x-commit-version")
			.map(|value| read_version("x-commit-version", Some(value)))
			.transpose()?,
		written_version: read_version("x-written-version", headers.get("x-written-version"))?,
		durable_version: read_version("x-durable-version", headers.get("x-durable-version"))?,
	}))
}

fn read_version(name: &str, value: Option<&HeaderValue>) -> Result<u64, ClientError> {
	let value =
		value.ok_or_else(|| ClientError::Decode(format!("the reply could not be read: {name} is missing")))?;
	value.to_str().ok().and_then(|text| text.parse().ok()).ok_or_else(|| {
		ClientError::Decode(format!("the reply could not be read: {name} is not a version, got {value:?}"))
	})
}

#[derive(Debug, Deserialize)]
struct HttpErrorResponse {
	code: String,
	error: String,
	#[serde(default)]
	diagnostic: Option<WithSources<Diagnostic>>,
}

#[derive(Debug, Deserialize)]
struct HttpAuthenticateResponse {
	status: String,
	token: Option<String>,
	identity: Option<String>,
	reason: Option<String>,
}

#[derive(Clone)]
pub struct HttpClient {
	inner: ReqwestClient,
	base_url: String,
	token: Option<String>,
	format: WireFormat,
}

impl HttpClient {
	pub async fn connect(url: &str, format: WireFormat) -> Result<Self, ValueError> {
		let inner =
			ReqwestClient::builder().timeout(Duration::from_seconds(30).unwrap().to_std()).build().unwrap(); // FIXME better error handling

		let base_url = url.trim_end_matches('/').to_string();

		Ok(Self {
			inner,
			base_url,
			token: None,
			format,
		})
	}

	pub fn with_client(client: ReqwestClient, url: &str, format: WireFormat) -> Result<Self, ValueError> {
		let base_url = url.trim_end_matches('/').to_string();
		Ok(Self {
			inner: client,
			base_url,
			token: None,
			format,
		})
	}

	pub fn authenticate(&mut self, token: &str) {
		self.token = Some(token.to_string());
	}

	pub async fn login_with_password(
		&mut self,
		identifier: &str,
		password: &str,
	) -> Result<LoginResult, ValueError> {
		let mut credentials = HashMap::new();
		credentials.insert("identifier".to_string(), identifier.to_string());
		credentials.insert("password".to_string(), password.to_string());
		self.login("password", credentials).await
	}

	pub async fn login_with_token(&mut self, token: &str) -> Result<LoginResult, ValueError> {
		let mut credentials = HashMap::new();
		credentials.insert("token".to_string(), token.to_string());
		self.login("token", credentials).await
	}

	pub async fn login(
		&mut self,
		method: &str,
		credentials: HashMap<String, String>,
	) -> Result<LoginResult, ValueError> {
		let body = json!({
			"method": method,
			"credentials": credentials
		});

		let url = format!("{}/v1/authenticate", self.base_url);
		let mut request = self.inner.post(&url).json(&body);
		if let Some(token) = &self.token {
			request = request.bearer_auth(token);
		}
		let response = request.send().await.map_err(transport)?;
		let response_body = response.text().await.map_err(transport)?;

		let auth: HttpAuthenticateResponse =
			from_str(&response_body).map_err(|_| self.parse_error_response(&response_body))?;

		if auth.status == "authenticated" {
			let token = auth.token.unwrap_or_default();
			let identity = auth.identity.unwrap_or_default();
			self.token = Some(token.clone());
			Ok(LoginResult {
				token,
				identity,
			})
		} else {
			let reason = auth.reason.unwrap_or_else(|| "Authentication failed".to_string());
			Err(ClientError::NotAuthenticated(reason).into())
		}
	}

	pub async fn logout(&mut self) -> Result<(), ValueError> {
		let token = match self.token.as_ref() {
			Some(t) => t.clone(),
			None => return Ok(()),
		};

		let url = format!("{}/v1/logout", self.base_url);
		let response = self.inner.post(&url).bearer_auth(&token).send().await.map_err(transport)?;

		let status = response.status();
		if status.is_success() {
			self.token = None;
			Ok(())
		} else {
			let body = response.text().await.map_err(transport)?;
			Err(self.parse_error_response(&body))
		}
	}

	pub async fn admin(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		Ok(self.admin_with_meta(rql, params).await?.result_sets)
	}

	pub async fn admin_with_meta(&self, rql: &str, params: Option<Params>) -> Result<AdminResult, ValueError> {
		let request = AdminRequest {
			rql: rql.to_string(),
			params: params.and_then(params_to_wire),
			format: None,
		};

		if self.format == WireFormat::Rbcf {
			let (result_sets, meta) = self.send_rbcf("/v1/admin", &request).await?;
			return Ok(AdminResult {
				result_sets,
				meta,
			});
		}

		let response = self.send_admin(&request).await?;
		let ws_response = Response {
			id: String::new(),
			payload: ResponsePayload::Admin(response),
		};
		parse_admin_response(ws_response)
	}

	pub async fn command(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		Ok(self.command_with_meta(rql, params).await?.result_sets)
	}

	pub async fn command_with_meta(&self, rql: &str, params: Option<Params>) -> Result<CommandResult, ValueError> {
		let request = CommandRequest {
			rql: rql.to_string(),
			params: params.and_then(params_to_wire),
			format: None,
		};

		if self.format == WireFormat::Rbcf {
			let (result_sets, meta) = self.send_rbcf("/v1/command", &request).await?;
			return Ok(CommandResult {
				result_sets,
				meta,
			});
		}

		let response = self.send_command(&request).await?;
		let ws_response = Response {
			id: String::new(),
			payload: ResponsePayload::Command(response),
		};
		parse_command_response(ws_response)
	}

	pub async fn query(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		Ok(self.query_with_meta(rql, params).await?.result_sets)
	}

	pub async fn query_with_meta(&self, rql: &str, params: Option<Params>) -> Result<QueryResult, ValueError> {
		let request = QueryRequest {
			rql: rql.to_string(),
			params: params.and_then(params_to_wire),
			format: None,
		};

		if self.format == WireFormat::Rbcf {
			let (result_sets, meta) = self.send_rbcf("/v1/query", &request).await?;
			return Ok(QueryResult {
				result_sets,
				meta,
			});
		}

		let response = self.send_query(&request).await?;
		let ws_response = Response {
			id: String::new(),
			payload: ResponsePayload::Query(response),
		};
		parse_query_response(ws_response)
	}

	async fn send_admin(&self, request: &AdminRequest) -> Result<AdminResponse, ValueError> {
		let url = format!("{}/v1/admin?format=results", self.base_url);
		let (response_body, meta) = self.send_request(&url, request).await?;

		match from_str::<HttpResultSetResponse>(&response_body) {
			Ok(response) => Ok(response.into_admin(meta)),
			Err(_) => Err(self.parse_error_response(&response_body)),
		}
	}

	async fn send_command(&self, request: &CommandRequest) -> Result<CommandResponse, ValueError> {
		let url = format!("{}/v1/command?format=results", self.base_url);
		let (response_body, meta) = self.send_request(&url, request).await?;

		match from_str::<HttpResultSetResponse>(&response_body) {
			Ok(response) => Ok(response.into_command(meta)),
			Err(_) => Err(self.parse_error_response(&response_body)),
		}
	}

	async fn send_query(&self, request: &QueryRequest) -> Result<QueryResponse, ValueError> {
		let url = format!("{}/v1/query?format=results", self.base_url);
		let (response_body, meta) = self.send_request(&url, request).await?;

		match from_str::<HttpResultSetResponse>(&response_body) {
			Ok(response) => Ok(response.into_query(meta)),
			Err(_) => Err(self.parse_error_response(&response_body)),
		}
	}

	pub async fn queue_claim(&self, request: QueueClaimRequest) -> Result<Vec<ResultSet>, ValueError> {
		let budget = request.wait_for.as_deref().and_then(|raw| parse_duration(Fragment::internal(raw)).ok());
		let timeout = budget.unwrap_or(Duration::zero()).try_add(Duration::from_seconds(30).unwrap())?;

		let url = format!("{}/v1/queue/claim?format=rbcf", self.base_url);
		let (bytes, _) = self.send_request_bytes_with_timeout(&url, &request, timeout).await?;
		decode_result_sets(&bytes)
			.map_err(|e| ClientError::Decode(format!("Failed to decode RBCF response: {}", e)).into())
	}

	async fn send_request_bytes_with_timeout<T: Serialize>(
		&self,
		url: &str,
		body: &T,
		timeout: Duration,
	) -> Result<(Vec<u8>, Option<ResponseMeta>), ValueError> {
		let mut request = self.inner.post(url).timeout(timeout.to_std()).json(body);

		if let Some(ref token) = self.token {
			request = request.bearer_auth(token);
		}

		let response = request.send().await.map_err(transport)?;

		if !response.status().is_success() {
			let body = response.text().await.map_err(transport)?;
			return Err(self.parse_error_response(&body));
		}

		let meta = extract_meta(response.headers())?;
		Ok((response.bytes().await.map_err(transport)?.to_vec(), meta))
	}

	async fn send_rbcf<T: Serialize>(
		&self,
		path: &str,
		body: &T,
	) -> Result<(Vec<ResultSet>, Option<ResponseMeta>), ValueError> {
		let url = format!("{}{}?format=rbcf", self.base_url, path);
		let (bytes, meta) = self.send_request_bytes(&url, body).await?;
		let result_sets = decode_result_sets(&bytes)
			.map_err(|e| ClientError::Decode(format!("Failed to decode RBCF response: {}", e)))?;
		Ok((result_sets, meta))
	}

	async fn send_request<T: Serialize>(
		&self,
		url: &str,
		body: &T,
	) -> Result<(String, Option<ResponseMeta>), ValueError> {
		let mut request = self.inner.post(url).json(body);

		if let Some(ref token) = self.token {
			request = request.bearer_auth(token);
		}

		let response = request.send().await.map_err(transport)?;
		let meta = extract_meta(response.headers())?;
		Ok((response.text().await.map_err(transport)?, meta))
	}

	async fn send_request_bytes<T: Serialize>(
		&self,
		url: &str,
		body: &T,
	) -> Result<(Vec<u8>, Option<ResponseMeta>), ValueError> {
		let mut request = self.inner.post(url).json(body);

		if let Some(ref token) = self.token {
			request = request.bearer_auth(token);
		}

		let response = request.send().await.map_err(transport)?;

		if !response.status().is_success() {
			let body = response.text().await.map_err(transport)?;
			return Err(self.parse_error_response(&body));
		}

		let meta = extract_meta(response.headers())?;
		Ok((response.bytes().await.map_err(transport)?.to_vec(), meta))
	}

	fn parse_error_response(&self, body: &str) -> ValueError {
		if let Ok(http_err) = from_str::<HttpErrorResponse>(body) {
			let diag = http_err.diagnostic.map(|carried| carried.value).unwrap_or_else(|| Diagnostic {
				code: http_err.code,
				message: http_err.error,
				..Default::default()
			});
			return ValueError(Box::new(diag));
		}

		if let Ok(err_response) = from_str::<ErrResponse>(body) {
			return ValueError(Box::new(err_response.diagnostic.value));
		}

		ClientError::Decode(format!("failed to parse response: {}", excerpt(body))).into()
	}
}

fn transport(error: ReqwestError) -> ValueError {
	ClientError::Transport(error.to_string()).into()
}

#[cfg(test)]
mod tests;
