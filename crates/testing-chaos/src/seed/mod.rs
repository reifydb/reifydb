// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::hash_map::{DefaultHasher, RandomState},
	env,
	hash::{BuildHasher, Hash, Hasher},
	panic::{self, AssertUnwindSafe},
	sync::LazyLock,
};

static PROCESS_BASE_SEED: LazyLock<u64> = LazyLock::new(random_base_seed);

pub fn run_iteration(name: &str, index: u64, body: fn(u64)) {
	let seed = iteration_seed(name, index);
	let outcome = panic::catch_unwind(AssertUnwindSafe(|| body(seed)));
	if let Err(payload) = outcome {
		report_failure(name, index, seed, replays(body, seed));
		panic::resume_unwind(payload);
	}
}

fn replays(body: fn(u64), seed: u64) -> bool {
	panic::catch_unwind(AssertUnwindSafe(|| body(seed))).is_err()
}

fn iteration_seed(name: &str, index: u64) -> u64 {
	resolve_seed(env_seed(), workload_base(*PROCESS_BASE_SEED, name), index)
}

fn workload_base(base: u64, name: &str) -> u64 {
	let mut h = DefaultHasher::new();
	base.hash(&mut h);
	name.hash(&mut h);
	h.finish()
}

fn resolve_seed(pinned: Option<u64>, base: u64, index: u64) -> u64 {
	pinned.unwrap_or_else(|| derive_seed(base, index))
}

fn report_failure(name: &str, index: u64, seed: u64, replays: bool) {
	let advice = if replays {
		format!("  reproduce: SEED={seed} cargo nextest run -E 'test(={name}_{index})'")
	} else {
		"  replay:    not seed reproducible, the body varies under a fixed seed".to_string()
	};
	eprintln!("\nchaos \"{name}\" iteration {index} FAILED\n  seed:      {seed}\n{advice}");
}

pub fn derive_seed(base: u64, salt: u64) -> u64 {
	let mut h = DefaultHasher::new();
	base.hash(&mut h);
	salt.hash(&mut h);
	h.finish()
}

fn random_base_seed() -> u64 {
	RandomState::new().build_hasher().finish()
}

fn env_seed() -> Option<u64> {
	env::var("SEED").ok().and_then(|s| s.trim().parse::<u64>().ok())
}

#[cfg(test)]
mod tests;
