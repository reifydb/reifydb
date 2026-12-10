// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::{
	ast::ast::{create::*, identity::*},
	bump::BumpBox,
};

use crate::fingerprint::walk::{
	FingerprintBuffer, fingerprint_ast_slice, tag,
	write::{write_ast_type, write_column_defs, write_statement, write_variants},
};

pub(crate) fn fingerprint_create(buf: &mut FingerprintBuffer, node: &BumpBox<'_, AstCreate<'_>>) {
	buf.write_u8(tag::CREATE);
	match node.as_ref() {
		AstCreate::Table(n) => {
			buf.write_u8(0x01);
			for ns in &n.table.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.table.name.text());
			write_column_defs(buf, &n.columns);
		}
		AstCreate::Namespace(n) => {
			buf.write_u8(0x02);
			for seg in &n.namespace.segments {
				buf.write_str(seg.text());
			}
		}
		AstCreate::DeferredView(n) => {
			buf.write_u8(0x03);
			for ns in &n.view.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.view.name.text());
			write_column_defs(buf, &n.columns);
			if let Some(stmt) = &n.as_clause {
				write_statement(buf, stmt);
			}
		}
		AstCreate::DeferredWindowedViewGroup(n) => {
			buf.write_u8(0x1e);
			for ns in &n.group.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.group.name.text());
			write_column_defs(buf, &n.columns);
			for member in &n.members {
				for ns in &member.view.namespace {
					buf.write_str(ns.text());
				}
				buf.write_str(member.view.name.text());
			}
			if let Some(stmt) = n.as_clauses.first() {
				write_statement(buf, stmt);
			}
		}
		AstCreate::DurableSubscription(n) => {
			buf.write_u8(0x1f);
			for ns in &n.subscription.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.subscription.name.text());
			write_column_defs(buf, &n.columns);
			write_statement(buf, &n.as_clause);
		}
		AstCreate::TransactionalView(n) => {
			buf.write_u8(0x04);
			for ns in &n.view.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.view.name.text());
			write_column_defs(buf, &n.columns);
			if let Some(stmt) = &n.as_clause {
				write_statement(buf, stmt);
			}
		}
		AstCreate::Series(n) => {
			buf.write_u8(0x05);
			for ns in &n.series.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.series.name.text());
			write_column_defs(buf, &n.columns);
		}
		AstCreate::RingBuffer(n) => {
			buf.write_u8(0x07);
			for ns in &n.ringbuffer.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.ringbuffer.name.text());
			write_column_defs(buf, &n.columns);
		}
		AstCreate::Queue(n) => {
			buf.write_u8(0x1c);
			for ns in &n.queue.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.queue.name.text());
			write_column_defs(buf, &n.columns);
		}
		AstCreate::Dictionary(n) => {
			buf.write_u8(0x08);
			for ns in &n.dictionary.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.dictionary.name.text());
			write_ast_type(buf, &n.value_type);
			write_ast_type(buf, &n.id_type);
		}
		AstCreate::Enum(n) => {
			buf.write_u8(0x09);
			for ns in &n.name.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.name.name.text());
			write_variants(buf, &n.variants);
		}
		AstCreate::Index(n) => {
			buf.write_u8(0x0A);
			for ns in &n.index.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.index.table.text());
			buf.write_str(n.index.name.text());
		}
		AstCreate::PrimaryKey(n) => {
			buf.write_u8(0x0B);
			for ns in &n.table.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.table.name.text());
		}
		AstCreate::ColumnProperty(n) => {
			buf.write_u8(0x0C);
			buf.write_str(n.column.name.text());
		}
		AstCreate::Procedure(n) => {
			buf.write_u8(0x0D);
			for ns in &n.name.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.name.name.text());
		}
		AstCreate::Event(n) => {
			buf.write_u8(0x0E);
			for ns in &n.name.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.name.name.text());
			write_variants(buf, &n.variants);
		}
		AstCreate::Handler(n) => {
			buf.write_u8(0x10);
			for ns in &n.name.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.name.name.text());
			for ns in &n.on_event.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.on_event.name.text());
			buf.write_str(n.on_variant.text());
			fingerprint_ast_slice(buf, &n.body);
		}
		AstCreate::Identity(n) => {
			buf.write_u8(0x11);
			buf.write_u8(n.kind.to_u8());
			buf.write_str(n.name.text());
			for entry in &n.entries {
				buf.write_str(entry.key.text());
				buf.write_str(entry.value.value());
			}
		}
		AstCreate::Role(n) => {
			buf.write_u8(0x12);
			buf.write_str(n.name.text());
		}
		AstCreate::Authentication(n) => {
			buf.write_u8(0x13);
			buf.write_str(n.user.text());
		}
		AstCreate::AuthenticationMethod(n) => {
			buf.write_u8(0x1d);
			buf.write_str(n.name.text());
			buf.write_str(n.ttl.fragment.text());
			if let Some(promote_guest) = &n.promote_guest {
				buf.write_str(promote_guest.fragment.text());
			}
			for setting in &n.settings {
				buf.write_str(setting.key.text());
				buf.write_str(setting.value.text());
			}
		}
		AstCreate::Policy(n) => {
			buf.write_u8(0x14);
			buf.write_str(n.target_type.as_str());
			if let Some(name) = &n.name {
				buf.write_str(name.text());
			}
			match &n.scope {
				AstPolicyScope::Specific(segments) => {
					buf.write_u8(0x01);
					for seg in segments {
						buf.write_str(seg.text());
					}
				}
				AstPolicyScope::NamespaceWide(ns) => {
					buf.write_u8(0x02);
					buf.write_str(ns.text());
				}
				AstPolicyScope::Global => buf.write_u8(0x03),
			}
		}
		AstCreate::Migration(n) => {
			buf.write_u8(0x15);
			buf.write_str(&n.name);
		}
		AstCreate::Test(n) => {
			buf.write_u8(0x16);
			for ns in &n.name.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.name.name.text());
		}
		AstCreate::Source(n) => {
			buf.write_u8(0x17);
			for ns in &n.name.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.name.name.text());
			buf.write_str(n.connector.text());
		}
		AstCreate::Sink(n) => {
			buf.write_u8(0x18);
			for ns in &n.name.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.name.name.text());
			buf.write_str(n.connector.text());
		}
		AstCreate::RemoteNamespace(n) => {
			buf.write_u8(0x19);
			for seg in &n.namespace.segments {
				buf.write_str(seg.text());
			}
			buf.write_str(n.grpc.text());
		}
		AstCreate::Binding(n) => {
			buf.write_u8(0x1a);
			for ns in &n.name.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.name.name.text());
			for ns in &n.procedure.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.procedure.name.text());
		}
		AstCreate::IdentityAttribute(n) => {
			buf.write_u8(0x1b);
			buf.write_str(n.name.text());
			write_ast_type(buf, &n.value_type);
		}
		AstCreate::Relationship(n) => {
			buf.write_u8(0x1c);
			buf.write_str(n.name.text());
			for ns in &n.source.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.source.name.text());
			buf.write_str(n.source_column.text());
			for ns in &n.target.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.target.name.text());
			buf.write_str(n.target_column.text());
			buf.write_str(n.cardinality.as_str());
			if let Some(j) = &n.junction {
				buf.write_u8(0x01);
				for ns in &j.table.namespace {
					buf.write_str(ns.text());
				}
				buf.write_str(j.table.name.text());
				buf.write_str(j.source_column.text());
				buf.write_str(j.target_column.text());
			} else {
				buf.write_u8(0x00);
			}
		}
	}
}
