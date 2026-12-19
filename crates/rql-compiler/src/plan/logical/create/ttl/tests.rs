// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_rql_syntax::{ast::ast::token::AstToken, token::tokenize};
use reifydb_runtime::version_epoch::EpochSampling;

use super::*;

#[test]
fn compile_ttl_accepts_compound_duration() {
	let shared_source: Arc<str> = Arc::from("2d2h");
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let token = tokens.as_slice()[0];
	let duration = AstToken {
		kind: token.kind,
		fragment: tokens.fragment(&token),
	};
	let ttl = Compiler::compile_ttl(AstTtl {
		duration,
		anchor: None,
	})
	.unwrap();
	assert_eq!(ttl.duration.as_nanos().unwrap(), 50i64 * 3600 * 1_000_000_000);
}

fn compile(literal: &str) -> Result<Ttl, ValueError> {
	let shared_source: Arc<str> = Arc::from(literal);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let token = tokens.as_slice()[0];
	let duration = AstToken {
		kind: token.kind,
		fragment: tokens.fragment(&token),
	};
	Compiler::compile_ttl(AstTtl {
		duration,
		anchor: None,
	})
}

#[test]
fn compile_ttl_accepts_a_sub_second_ttl() {
	assert!(compile("500ms").is_ok(), "a sub-second ttl must compile now that expiry is per-row");
	assert!(compile("1ms").is_ok(), "and precision goes well below that");
}

#[test]
fn compile_ttl_accepts_a_ttl_beyond_the_old_epoch_coverage() {
	let beyond = format!("{}d", EpochSampling::default().guaranteed_coverage().seconds() / (24 * 60 * 60) + 1);

	assert!(compile(&beyond).is_ok(), "a ttl past the old epoch coverage must compile: {beyond}");
	assert!(compile("3650d").is_ok(), "and there is no upper bound short of duration overflow");
}

#[test]
fn compile_ttl_still_rejects_a_non_positive_ttl() {
	assert!(compile("0s").is_err(), "a zero ttl must not compile");
}
