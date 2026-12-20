// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn test_config() -> RuntimeConfig {
	RuntimeConfig::default()
}

fn test_pools() -> PoolConfig {
	PoolConfig {
		signal_threads: 2,
		storage_threads: 1,
		relief_threads: 1,
		flow_threads: 2,
		subscription_threads: 2,
		maintenance_threads: 1,
		task_threads: 2,
		compute_threads: 2,
		async_threads: 2,
	}
}

#[test]
fn test_runtime_creation() {
	let runtime = Runtime::from_config(test_config(), test_pools());
	let result = runtime.block_on(async { 42 });
	assert_eq!(result, 42);
}

#[test]
fn test_spawn() {
	let runtime = Runtime::from_config(test_config(), test_pools());
	let handle = runtime.spawn(async { 123 });
	let result = runtime.block_on(handle).unwrap();
	assert_eq!(result, 123);
}

#[test]
fn test_actor_system_accessible() {
	let runtime = Runtime::from_config(test_config(), test_pools());
	let _system = runtime.actor_system();
}

#[test]
fn test_shutdown_drops_runtime() {
	let runtime = Runtime::from_config(test_config(), test_pools());
	let spawner = runtime.spawner();
	assert!(spawner.is_alive());
	drop(runtime);
	assert!(!spawner.is_alive());
}

#[test]
fn a_default_config_keeps_the_real_clock() {
	// a mock default outside dst would freeze time for every production database
	assert!(!RuntimeConfig::default().clock.is_mock(), "the real build default clock must stay real");
}
