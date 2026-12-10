// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::ast::ast::drop::*;

use crate::fingerprint::walk::{FingerprintBuffer, tag};

pub(crate) fn fingerprint_drop(buf: &mut FingerprintBuffer, node: &AstDrop<'_>) {
	buf.write_u8(tag::DROP);
	match node {
		AstDrop::Table(n) => {
			buf.write_u8(0x01);
			for ns in &n.table.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.table.name.text());
		}
		AstDrop::View(n) => {
			buf.write_u8(0x02);
			for ns in &n.view.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.view.name.text());
		}
		AstDrop::RingBuffer(n) => {
			buf.write_u8(0x03);
			for ns in &n.ringbuffer.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.ringbuffer.name.text());
		}
		AstDrop::Queue(n) => {
			buf.write_u8(0x14);
			for ns in &n.queue.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.queue.name.text());
		}
		AstDrop::Namespace(n) => {
			buf.write_u8(0x04);
			for seg in &n.namespace.segments {
				buf.write_str(seg.text());
			}
		}
		AstDrop::Dictionary(n) => {
			buf.write_u8(0x05);
			for ns in &n.dictionary.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.dictionary.name.text());
		}
		AstDrop::Enum(n) => {
			buf.write_u8(0x06);
			for ns in &n.sumtype.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.sumtype.name.text());
		}
		AstDrop::Series(n) => {
			buf.write_u8(0x08);
			for ns in &n.series.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.series.name.text());
		}
		AstDrop::Identity(n) => {
			buf.write_u8(0x09);
			buf.write_u8(n.kind.to_u8());
			buf.write_str(n.name.text());
		}
		AstDrop::Role(n) => {
			buf.write_u8(0x0A);
			buf.write_str(n.name.text());
		}
		AstDrop::Authentication(n) => {
			buf.write_u8(0x0B);
			buf.write_str(n.user.text());
		}
		AstDrop::AuthenticationMethod(n) => {
			buf.write_u8(0x15);
			buf.write_str(n.name.text());
		}
		AstDrop::Policy(n) => {
			buf.write_u8(0x0C);
			buf.write_str(n.target_type.as_str());
			buf.write_str(n.name.text());
		}
		AstDrop::Source(n) => {
			buf.write_u8(0x0D);
			for ns in &n.source.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.source.name.text());
		}
		AstDrop::WindowedViewGroup(n) => {
			buf.write_u8(0x16);
			for ns in &n.group.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.group.name.text());
		}
		AstDrop::DurableSubscription(n) => {
			buf.write_u8(0x17);
			for ns in &n.subscription.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.subscription.name.text());
		}
		AstDrop::Sink(n) => {
			buf.write_u8(0x0E);
			for ns in &n.sink.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.sink.name.text());
		}
		AstDrop::Procedure(n) => {
			buf.write_u8(0x0F);
			for ns in &n.procedure.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.procedure.name.text());
		}
		AstDrop::Handler(n) => {
			buf.write_u8(0x10);
			for ns in &n.handler.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.handler.name.text());
		}
		AstDrop::Test(n) => {
			buf.write_u8(0x11);
			for ns in &n.test.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.test.name.text());
		}
		AstDrop::Binding(n) => {
			buf.write_u8(0x12);
			for ns in &n.binding.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.binding.name.text());
		}
		AstDrop::IdentityAttribute(n) => {
			buf.write_u8(0x13);
			buf.write_str(n.name.text());
		}
		AstDrop::Relationship(n) => {
			buf.write_u8(0x14);
			if n.if_exists {
				buf.write_u8(0x01);
			} else {
				buf.write_u8(0x00);
			}
			buf.write_str(n.name.text());
			for ns in &n.source.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.source.name.text());
		}
	}
}
