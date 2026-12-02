// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::{
	ast::ast::{alter::*, identity::*},
	bump::BumpBox,
};

use crate::fingerprint::walk::{FingerprintBuffer, fingerprint_ast, tag, write::write_ast_type};

pub(crate) fn fingerprint_alter(buf: &mut FingerprintBuffer, node: &BumpBox<'_, AstAlter<'_>>) {
	buf.write_u8(tag::ALTER);
	match &**node {
		AstAlter::Sequence(n) => {
			buf.write_u8(0x01);
			for ns in &n.sequence.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.sequence.name.text());
			buf.write_str(n.column.text());
		}
		AstAlter::Policy(n) => {
			buf.write_u8(0x02);
			buf.write_str(n.target_type.as_str());
			buf.write_str(n.name.text());
			match n.action {
				AstAlterPolicyAction::Enable => buf.write_u8(0x01),
				AstAlterPolicyAction::Disable => buf.write_u8(0x02),
			}
		}
		AstAlter::AuthenticationMethod(n) => {
			buf.write_u8(0x06);
			buf.write_str(n.name.text());
			if let Some(ttl) = &n.ttl {
				buf.write_str(ttl.fragment.text());
			}
			if let Some(promote_guest) = &n.promote_guest {
				buf.write_str(promote_guest.fragment.text());
			}
			for setting in &n.settings {
				buf.write_str(setting.key.text());
				buf.write_str(setting.value.text());
			}
		}
		AstAlter::Table(n) => {
			buf.write_u8(0x03);
			for ns in &n.table.namespace {
				buf.write_str(ns.text());
			}
			buf.write_str(n.table.name.text());
			match &n.action {
				AstAlterTableAction::AddColumn {
					column,
				} => {
					buf.write_u8(0x01);
					buf.write_str(column.name.text());
					write_ast_type(buf, &column.ty);
				}
				AstAlterTableAction::DropColumn {
					column,
				} => {
					buf.write_u8(0x02);
					buf.write_str(column.text());
				}
				AstAlterTableAction::RenameColumn {
					old_name,
					new_name,
				} => {
					buf.write_u8(0x03);
					buf.write_str(old_name.text());
					buf.write_str(new_name.text());
				}
				AstAlterTableAction::DropPartition {
					spec,
					remove_registry,
				} => {
					buf.write_u8(0x04);
					buf.write_u8(*remove_registry as u8);
					for kv in &spec.keyed_values {
						buf.write_str(kv.key.text());
						fingerprint_ast(buf, &kv.value);
					}
				}
			}
		}
		AstAlter::RemoteNamespace(n) => {
			buf.write_u8(0x04);
			for seg in &n.namespace.segments {
				buf.write_str(seg.text());
			}
			buf.write_str(n.grpc.text());
		}
		AstAlter::Identity(n) => {
			buf.write_u8(0x05);
			buf.write_str(n.name.text());
			for entry in &n.entries {
				buf.write_str(entry.key.text());
				buf.write_str(entry.value.value());
			}
		}
	}
}
