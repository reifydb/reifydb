// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_single_threaded))]
use std::{
	collections::HashMap,
	sync::mpsc::{self, Receiver},
};

#[cfg(not(reifydb_single_threaded))]
use reifydb_client::{GrpcClient, WireFormat};
#[cfg(not(reifydb_single_threaded))]
use reifydb_codec::result_set::ResultSet;
#[cfg(not(reifydb_single_threaded))]
use reifydb_runtime::sync::mutex::Mutex;
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::error::Diagnostic;
use reifydb_value::error::ValueError;
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::params::Params;
#[cfg(not(reifydb_single_threaded))]
use tokio::runtime::Handle;

pub mod position;

#[cfg(not(reifydb_single_threaded))]
type CacheKey = (String, Option<String>);

#[cfg(not(reifydb_single_threaded))]
pub struct RemoteRegistry {
	handle: Mutex<Option<Handle>>,
	clients: Mutex<HashMap<CacheKey, GrpcClient>>,
}

#[cfg(not(reifydb_single_threaded))]
struct RemoteQuery<'a> {
	address: &'a str,
	token: Option<&'a str>,
	rql: &'a str,
	params: Option<Params>,
}

#[cfg(not(reifydb_single_threaded))]
impl RemoteRegistry {
	pub fn new(handle: Handle) -> Self {
		Self {
			handle: Mutex::new(Some(handle)),
			clients: Mutex::new(HashMap::new()),
		}
	}

	pub fn shutdown(&self) {
		self.clients.lock().clear();
		*self.handle.lock() = None;
	}

	fn handle(&self) -> Result<Handle, ValueError> {
		self.handle.lock().clone().ok_or_else(|| {
			ValueError(Box::new(Diagnostic {
				code: "REMOTE_003".to_string(),
				message: "remote runtime has been shut down".to_string(),
				..Default::default()
			}))
		})
	}

	pub fn forward_query(
		&self,
		address: &str,
		rql: &str,
		params: Params,
		token: Option<&str>,
	) -> Result<Vec<ResultSet>, ValueError> {
		let params = sent_params(params);
		let query = RemoteQuery {
			address,
			token,
			rql,
			params,
		};
		let client = self.get_or_connect(address, token)?;
		let params = query.params.clone();
		match self.run_query(&client, rql, params) {
			Ok(result_sets) => Ok(result_sets),
			Err(error) if is_transport_error(&error) => self.retry_query(query),
			Err(error) => Err(error),
		}
	}

	fn retry_query(&self, query: RemoteQuery<'_>) -> Result<Vec<ResultSet>, ValueError> {
		self.evict(query.address, query.token);
		let client = self.get_or_connect(query.address, query.token)?;
		self.run_query(&client, query.rql, query.params)
	}

	fn run_query(
		&self,
		client: &GrpcClient,
		rql: &str,
		params: Option<Params>,
	) -> Result<Vec<ResultSet>, ValueError> {
		let handle = self.handle()?;
		let answer = spawn_query(handle, client, rql, params);
		receive(answer, "remote query channel closed")
	}

	fn get_or_connect(&self, address: &str, token: Option<&str>) -> Result<GrpcClient, ValueError> {
		let key = cache_key(address, token);
		if let Some(client) = self.find_client(&key) {
			return Ok(client);
		}
		let client = self.connect(address, token)?;
		self.keep_client(key, &client);
		Ok(client)
	}

	fn find_client(&self, key: &CacheKey) -> Option<GrpcClient> {
		self.clients.lock().get(key).cloned()
	}

	fn keep_client(&self, key: CacheKey, client: &GrpcClient) {
		self.clients.lock().entry(key).or_insert_with(|| client.clone());
	}

	fn evict(&self, address: &str, token: Option<&str>) {
		let key = cache_key(address, token);
		self.forget_client(&key);
	}

	fn forget_client(&self, key: &CacheKey) {
		self.clients.lock().remove(key);
	}

	fn connect(&self, address: &str, token: Option<&str>) -> Result<GrpcClient, ValueError> {
		let handle = self.handle()?;
		let answer = spawn_connect(handle, address);
		let mut client = receive(answer, "remote connect channel closed")?;
		if let Some(token) = token {
			client.authenticate(token);
		}
		Ok(client)
	}
}

#[cfg(not(reifydb_single_threaded))]
fn sent_params(params: Params) -> Option<Params> {
	match &params {
		Params::None => None,
		_ => Some(params),
	}
}

#[cfg(not(reifydb_single_threaded))]
fn spawn_query(
	handle: Handle,
	client: &GrpcClient,
	rql: &str,
	params: Option<Params>,
) -> Receiver<Result<Vec<ResultSet>, ValueError>> {
	let client = client.clone();
	let rql = rql.to_string();
	let (tx, rx) = mpsc::sync_channel(1);

	handle.spawn(async move {
		let result = client.query(&rql, params).await;
		let _ = tx.send(result);
	});
	rx
}

#[cfg(not(reifydb_single_threaded))]
fn spawn_connect(handle: Handle, address: &str) -> Receiver<Result<GrpcClient, ValueError>> {
	let address_owned = address.to_string();
	let (tx, rx) = mpsc::sync_channel(1);

	handle.spawn(async move {
		let result = GrpcClient::connect(&address_owned, WireFormat::Rbcf).await;
		let _ = tx.send(result);
	});
	rx
}

#[cfg(not(reifydb_single_threaded))]
fn receive<T>(answer: Receiver<Result<T, ValueError>>, closed_message: &str) -> Result<T, ValueError> {
	answer.recv().map_err(|_| {
		ValueError(Box::new(Diagnostic {
			code: "REMOTE_003".to_string(),
			message: closed_message.to_string(),
			..Default::default()
		}))
	})?
}

#[cfg(not(reifydb_single_threaded))]
fn cache_key(address: &str, token: Option<&str>) -> CacheKey {
	(address.to_string(), token.map(str::to_string))
}

#[cfg(not(reifydb_single_threaded))]
fn is_transport_error(err: &ValueError) -> bool {
	matches!(err.0.code.as_str(), "CONNECTION_LOST" | "TRANSPORT")
}

pub fn is_remote_query(err: &ValueError) -> bool {
	err.0.code == "REMOTE_001"
}

#[cfg(test)]
mod tests;
