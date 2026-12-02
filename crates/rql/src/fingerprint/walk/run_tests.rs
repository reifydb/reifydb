// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::ast::ast::create_object::*;

use crate::fingerprint::walk::{FingerprintBuffer, tag};

pub(crate) fn fingerprint_run_tests(buf: &mut FingerprintBuffer, node: &AstRunTests<'_>) {
	buf.write_u8(tag::RUN_TESTS);
	match node {
		AstRunTests::All {
			..
		} => buf.write_u8(0x01),
		AstRunTests::Namespace {
			namespace,
			..
		} => {
			buf.write_u8(0x02);
			for seg in &namespace.segments {
				buf.write_str(seg.text());
			}
		}
		AstRunTests::Single {
			test,
			..
		} => {
			buf.write_u8(0x03);
			for ns in &test.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(test.name.text());
		}
	}
}
