// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::testing;

pub const ASYNC: u16 = 1;
pub const ASYNC_TESTING: u16 = 1;

pub const SIGNAL: u16 = 2;
pub const SIGNAL_TESTING: u16 = 1;

pub const STORAGE: u16 = 6;
pub const STORAGE_TESTING: u16 = 1;

pub const RELIEF: u16 = 1;
pub const RELIEF_TESTING: u16 = 1;

pub const FLOW: u16 = 2;
pub const FLOW_TESTING: u16 = 2;

pub const SUBSCRIPTION: u16 = 2;
pub const SUBSCRIPTION_TESTING: u16 = 2;

pub const TASK: u16 = 2;
pub const TASK_TESTING: u16 = 1;

pub const COMPUTE: u16 = 2;
pub const COMPUTE_TESTING: u16 = 1;

pub const MAINTENANCE: u16 = 1;
pub const MAINTENANCE_TESTING: u16 = 1;

pub const EPHEMERAL_SUBSCRIPTION_WORKER: u16 = 0;
pub const EPHEMERAL_SUBSCRIPTION_WORKER_TESTING: u16 = 0;

pub fn r#async() -> u16 {
	if testing() {
		ASYNC_TESTING
	} else {
		ASYNC
	}
}

pub fn signal() -> u16 {
	if testing() {
		SIGNAL_TESTING
	} else {
		SIGNAL
	}
}

pub fn storage() -> u16 {
	if testing() {
		STORAGE_TESTING
	} else {
		STORAGE
	}
}

pub fn relief() -> u16 {
	if testing() {
		RELIEF_TESTING
	} else {
		RELIEF
	}
}

pub fn flow() -> u16 {
	if testing() {
		FLOW_TESTING
	} else {
		FLOW
	}
}

pub fn subscription() -> u16 {
	if testing() {
		SUBSCRIPTION_TESTING
	} else {
		SUBSCRIPTION
	}
}

pub fn task() -> u16 {
	if testing() {
		TASK_TESTING
	} else {
		TASK
	}
}

pub fn compute() -> u16 {
	if testing() {
		COMPUTE_TESTING
	} else {
		COMPUTE
	}
}

pub fn maintenance() -> u16 {
	if testing() {
		MAINTENANCE_TESTING
	} else {
		MAINTENANCE
	}
}

pub fn ephemeral_subscription_worker() -> u16 {
	if testing() {
		EPHEMERAL_SUBSCRIPTION_WORKER_TESTING
	} else {
		EPHEMERAL_SUBSCRIPTION_WORKER
	}
}
