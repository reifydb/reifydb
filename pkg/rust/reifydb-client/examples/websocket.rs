// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use std::{env, error::Error};

use reifydb_client::{WireFormat, WsClient};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
	let mut client = WsClient::connect("ws://localhost:8090", WireFormat::Results).await?;

	let token = env::var("REIFYDB_TOKEN").unwrap_or_else(|_| "root".to_string());
	client.authenticate(&token).await?;

	println!("Connected to ReifyDB via WebSocket");

	let result = client.query("from system.tables", None).await?;

	println!("Query executed: {} result sets returned", result.len());

	for result_set in result {
		println!("{}", result_set);
	}

	client.close().await?;

	Ok(())
}
