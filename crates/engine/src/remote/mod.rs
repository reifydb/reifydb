// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_single_threaded))]
use std::{collections::HashMap, sync::mpsc};

#[cfg(not(reifydb_single_threaded))]
use reifydb_client::{GrpcClient, WireFormat};
#[cfg(not(reifydb_single_threaded))]
use reifydb_runtime::sync::mutex::Mutex;
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::error::Diagnostic;
use reifydb_value::error::ValueError;
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::{params::Params, value::frame::frame::Frame};
#[cfg(not(reifydb_single_threaded))]
use tokio::runtime::Handle;

#[cfg(not(reifydb_single_threaded))]
type CacheKey = (String, Option<String>);

#[cfg(not(reifydb_single_threaded))]
pub struct RemoteRegistry {
	handle: Mutex<Option<Handle>>,
	clients: Mutex<HashMap<CacheKey, GrpcClient>>,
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
	) -> Result<Vec<Frame>, ValueError> {
		let params_opt = match &params {
			Params::None => None,
			_ => Some(params),
		};

		let client = self.get_or_connect(address, token)?;
		match self.run_query(&client, rql, params_opt.clone()) {
			Ok(frames) => Ok(frames),
			Err(e) if is_transport_error(&e) => {
				self.evict(address, token);
				let client = self.get_or_connect(address, token)?;
				self.run_query(&client, rql, params_opt)
			}
			Err(e) => Err(e),
		}
	}

	fn run_query(&self, client: &GrpcClient, rql: &str, params: Option<Params>) -> Result<Vec<Frame>, ValueError> {
		let client = client.clone();
		let rql = rql.to_string();
		let (tx, rx) = mpsc::sync_channel(1);

		self.handle()?.spawn(async move {
			let result = client.query(&rql, params).await;
			let _ = tx.send(result);
		});

		rx.recv().map_err(|_| {
			ValueError(Box::new(Diagnostic {
				code: "REMOTE_003".to_string(),
				message: "remote query channel closed".to_string(),
				..Default::default()
			}))
		})?
	}

	fn get_or_connect(&self, address: &str, token: Option<&str>) -> Result<GrpcClient, ValueError> {
		let key = cache_key(address, token);
		if let Some(c) = self.clients.lock().get(&key) {
			return Ok(c.clone());
		}
		let client = self.connect(address, token)?;
		self.clients.lock().entry(key).or_insert_with(|| client.clone());
		Ok(client)
	}

	fn evict(&self, address: &str, token: Option<&str>) {
		self.clients.lock().remove(&cache_key(address, token));
	}

	#[cfg(test)]
	fn cache_len(&self) -> usize {
		self.clients.lock().len()
	}

	fn connect(&self, address: &str, token: Option<&str>) -> Result<GrpcClient, ValueError> {
		let address_owned = address.to_string();
		let (tx, rx) = mpsc::sync_channel(1);

		self.handle()?.spawn(async move {
			let result = GrpcClient::connect(&address_owned, WireFormat::Rbcf).await;
			let _ = tx.send(result);
		});

		let mut client = rx.recv().map_err(|_| {
			ValueError(Box::new(Diagnostic {
				code: "REMOTE_003".to_string(),
				message: "remote connect channel closed".to_string(),
				..Default::default()
			}))
		})??;
		if let Some(token) = token {
			client.authenticate(token);
		}
		Ok(client)
	}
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
