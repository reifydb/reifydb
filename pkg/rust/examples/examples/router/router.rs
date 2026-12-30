// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_test_dylib)]
extern crate reifydb_test_dylib;

use reifydb::{Params, WithSubsystem, server};
use tracing::info;

fn main() {
	let db = server::memory()
		.with_tracing(|c| c.with_console(|f| f.color(true)))
		.with_grpc(|c| c.bind_addr("[::1]:50051"))
		.build()
		.unwrap();

	let port = db.sub_server_grpc().unwrap().port().unwrap();
	info!("Router gRPC listening on [::1]:{}", port);

	// Create a remote namespace that points to the data server
	info!("Creating remote namespace store -> [::1]:50052");
	db.admin_as_root(
		"CREATE REMOTE NAMESPACE store WITH { grpc: 'http://[::1]:50052', token: 'service-token' };",
		Params::None,
	)
	.unwrap();

	// Query 1: FROM store::products - transparently forwarded to data server
	info!("--- Query: FROM store::products ---");
	match db.query_as_root("FROM store::products", Params::None) {
		Ok(result_sets) => {
			for result_set in &result_sets {
				info!("{}", result_set);
			}
		}
		Err(e) => info!("Error: {}", e),
	}

	// Query 2: FROM store::products with filter - forwarded filter
	info!("--- Query: FROM store::products FILTER price > 50 ---");
	match db.query_as_root("FROM store::products FILTER price > 50", Params::None) {
		Ok(result_sets) => {
			for result_set in &result_sets {
				info!("{}", result_set);
			}
		}
		Err(e) => info!("Error: {}", e),
	}

	// Query 3: Try INSERT into remote namespace - should get REMOTE_002 error
	info!("--- Command: INSERT into remote namespace (expect REMOTE_002 error) ---");
	match db.command_as_root(r#"INSERT store::products [{ id: 6, name: "Cable", price: 9.99 }];"#, Params::None) {
		Ok(result_sets) => {
			for result_set in &result_sets {
				info!("Unexpected success: {}", result_set);
			}
		}
		Err(e) => info!("Expected error: {}", e),
	}

	info!("Router demo complete.");
}
