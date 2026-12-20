// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::scenario::registry::by_name;

use super::{load_connections::LoadConnections, requests::Requests, seed_rows::SeedRows, *};

fn config(scenario: &str) -> Config {
	Config {
		protocol: Protocol::Http,
		host: "127.0.0.1".to_string(),
		port: None,
		admin_port: None,
		token: None,
		scenario: scenario.to_string(),
		profile: None,
		query: None,
		list: false,
		connections: None,
		requests: None,
		duration: None,
		table_size: None,
		warmup: 0,
		quiet: true,
		seed: None,
	}
}

#[test]
fn test_parse_duration() {
	assert_eq!(parse_duration("30s").unwrap(), Duration::from_seconds(30).unwrap());
	assert_eq!(parse_duration("5m").unwrap(), Duration::from_seconds(300).unwrap());
	assert_eq!(parse_duration("1h").unwrap(), Duration::from_seconds(3600).unwrap());
	assert_eq!(parse_duration("500ms").unwrap(), Duration::from_milliseconds(500).unwrap());
	assert_eq!(parse_duration("60").unwrap(), Duration::from_seconds(60).unwrap());
}

#[test]
fn a_profile_supplies_threads_stop_and_scale() {
	// The whole point of naming a profile is that one flag pins all three axes; if any of
	// them silently fell back to a default the reported scaling curve would be a fiction.
	let mut config = config("read");
	config.profile = Some("t8_100k".to_string());

	let scenario = by_name("read").unwrap();
	let resolved = config.resolve(&scenario).unwrap();

	assert_eq!(resolved.connections, 8);
	assert_eq!(resolved.scale, 100_000);
	assert_eq!(resolved.stop, StopCondition::Iterations(100_000));
}

#[test]
fn explicit_flags_override_the_profile() {
	let mut config = config("read");
	config.profile = Some("t8_100k".to_string());
	config.connections = Some(2);
	config.table_size = Some(500);
	config.requests = Some(7);

	let scenario = by_name("read").unwrap();
	let resolved = config.resolve(&scenario).unwrap();

	assert_eq!(resolved.connections, 2);
	assert_eq!(resolved.scale, 500);
	assert_eq!(resolved.stop, StopCondition::Iterations(7));
}

#[test]
fn duration_takes_precedence_over_a_request_count() {
	let mut config = config("read");
	config.requests = Some(10);
	config.duration = Some(Duration::from_seconds(30).unwrap());

	let scenario = by_name("read").unwrap();
	let resolved = config.resolve(&scenario).unwrap();

	assert_eq!(resolved.stop, StopCondition::Duration(Duration::from_seconds(30).unwrap()));
}

#[test]
fn omitting_the_profile_keeps_the_historical_defaults() {
	// Existing invocations that never passed --profile must behave exactly as before.
	let scenario = by_name("read").unwrap();
	let resolved = config("read").resolve(&scenario).unwrap();

	assert_eq!(resolved.connections, LoadConnections::DEFAULT.connections());
	assert_eq!(resolved.scale, SeedRows::DEFAULT.rows());
	assert_eq!(resolved.stop, StopCondition::Iterations(Requests::DEFAULT.requests()));
}

#[test]
fn a_manual_dataset_reports_no_scale_to_seed() {
	// `write` seeds nothing; asking it to generate rows would invent a table the scenario
	// never described.
	let mut config = config("write");
	config.table_size = Some(999);

	let scenario = by_name("write").unwrap();
	assert_eq!(config.resolve(&scenario).unwrap().scale, 0);
}

#[test]
fn an_unknown_profile_is_rejected_with_the_available_names() {
	let mut config = config("read");
	config.profile = Some("t99_9m".to_string());

	let scenario = by_name("read").unwrap();
	let error = config.resolve(&scenario).unwrap_err();

	assert!(error.contains("has no profile 't99_9m'"), "{}", error);
	assert!(error.contains("t1_10k"), "{}", error);
}

#[test]
fn zero_connections_is_rejected_rather_than_dividing_by_zero() {
	let mut config = config("read");
	config.connections = Some(0);

	let scenario = by_name("read").unwrap();
	assert!(config.resolve(&scenario).is_err());
}
