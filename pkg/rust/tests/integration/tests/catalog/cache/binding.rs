// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	core::{
		common::CommitVersion,
		interface::catalog::binding::{BindingFormat, BindingProtocol, HttpMethod},
	},
	testing::db::TestDb,
};

#[test]
fn create_binding_propagates_to_materialized_cache() {
	let db = TestDb::builder().running_clock().memory(|builder| builder);

	db.admin("create namespace demo");
	db.admin("create procedure demo::greet as { \"hi\" }");
	db.admin(
		"create http binding demo::greet_http for demo::greet with { method: \"POST\", path: \"/demo/greet\", format: \"json\" }",
	);

	let cat = db.catalog();
	let mat = cat.cache();
	let ns = mat.find_namespace_by_name_at("demo", CommitVersion(u64::MAX)).unwrap();
	let binding = mat.find_binding_by_name_at(ns.id(), "greet_http", CommitVersion(u64::MAX)).unwrap();
	let proc = mat.find_procedure_by_name_at(ns.id(), "greet", CommitVersion(u64::MAX)).unwrap();
	assert_eq!(binding.name, "greet_http");
	assert_eq!(binding.namespace, ns.id());
	assert_eq!(binding.procedure_id, proc.id());
	assert_eq!(binding.format, BindingFormat::Json);
	assert!(matches!(
		binding.protocol,
		BindingProtocol::Http {
			method: HttpMethod::Post,
			ref path,
		} if path == "/demo/greet"
	));
}
