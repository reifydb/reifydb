// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::error::Error;

use reifydb_client::{ResultSet, WireFormat, WsClient};

pub async fn execute_command(host: &str, port: u16, token: Option<String>, rql: &str) -> Result<(), Box<dyn Error>> {
	let mut client = WsClient::connect(&format!("ws://{}:{}", host, port), WireFormat::Results)
		.await
		.map_err(|e| format!("Failed to connect to WebSocket server: {}", e))?;

	if let Some(ref token) = token {
		client.authenticate(token).await.map_err(|e| format!("Failed to authenticate: {}", e))?;
	}

	println!("=== Command ===");
	println!("{}\n", rql);

	let result = client.command(rql, None).await.map_err(|e| format!("Failed to execute command: {}", e))?;

	print_command_result(&result);
	println!();

	client.close().await?;

	Ok(())
}

fn print_command_result(result_sets: &[ResultSet]) {
	if result_sets.is_empty() {
		println!("Command executed successfully (no results)");
		return;
	}

	for (i, result_set) in result_sets.iter().enumerate() {
		if result_sets.len() > 1 {
			println!("--- Result set {} ---", i + 1);
		}
		println!("{}", result_set);
	}
}
