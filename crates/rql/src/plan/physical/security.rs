// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections;

use reifydb_catalog::error::CatalogError;
use reifydb_core::error::diagnostic::catalog::namespace_not_found;
use reifydb_rql_frontend::ast::ast::identity::{AstAlterPolicyAction, AstPolicyScope};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::{
	convert_data_type_with_constraints,
	expression::ExpressionCompiler,
	nodes,
	plan::{
		logical,
		physical::{Compiler, PhysicalPlan},
	},
};

impl<'bump> Compiler<'bump> {
	#[inline(never)]
	pub(crate) fn compile_create_identity(
		&mut self,
		node: logical::security::CreateIdentityNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let mut attributes = Vec::with_capacity(node.entries.len());
		for entry in node.entries {
			attributes.push(nodes::security::IdentityAttributeAssignment {
				name: self.interner.intern_fragment(&entry.key),
				value: ExpressionCompiler::compile(entry.value)?,
			});
		}
		return Ok(PhysicalPlan::CreateIdentity(nodes::security::CreateIdentityNode {
			name: self.interner.intern_fragment(&node.name),
			kind: node.kind,
			attributes,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_alter_identity(
		&mut self,
		node: logical::security::AlterIdentityNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let mut attributes = Vec::with_capacity(node.entries.len());
		for entry in node.entries {
			attributes.push(nodes::security::IdentityAttributeAssignment {
				name: self.interner.intern_fragment(&entry.key),
				value: ExpressionCompiler::compile(entry.value)?,
			});
		}
		return Ok(PhysicalPlan::AlterIdentity(nodes::security::AlterIdentityNode {
			name: self.interner.intern_fragment(&node.name),
			attributes,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_create_identity_attribute(
		&mut self,
		node: logical::security::CreateIdentityAttributeNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let constraint = convert_data_type_with_constraints(&node.value_type)?;
		if constraint.is_optional() {
			return Err(CatalogError::IdentityAttributeOptional {
				name: node.name.text().to_string(),
				fragment: self.interner.intern_fragment(&node.name),
			}
			.into());
		}
		let value_type = constraint.get_type();
		return Ok(PhysicalPlan::CreateIdentityAttribute(nodes::security::CreateIdentityAttributeNode {
			name: self.interner.intern_fragment(&node.name),
			value_type,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_grant(
		&mut self,
		node: logical::security::GrantNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::Grant(nodes::security::GrantNode {
			role: self.interner.intern_fragment(&node.role),
			user: self.interner.intern_fragment(&node.user),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_revoke(
		&mut self,
		node: logical::security::RevokeNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::Revoke(nodes::security::RevokeNode {
			role: self.interner.intern_fragment(&node.role),
			user: self.interner.intern_fragment(&node.user),
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_drop_identity(
		&mut self,
		node: logical::security::DropIdentityNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::DropIdentity(nodes::security::DropIdentityNode {
			name: self.interner.intern_fragment(&node.name),
			kind: node.kind,
			if_exists: node.if_exists,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_drop_identity_attribute(
		&mut self,
		node: logical::security::DropIdentityAttributeNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::DropIdentityAttribute(nodes::security::DropIdentityAttributeNode {
			name: self.interner.intern_fragment(&node.name),
			if_exists: node.if_exists,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_drop_role(
		&mut self,
		node: logical::security::DropRoleNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::DropRole(nodes::security::DropRoleNode {
			name: self.interner.intern_fragment(&node.name),
			if_exists: node.if_exists,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_create_authentication(
		&mut self,
		node: logical::security::CreateAuthenticationNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let mut method_str = String::new();
		let mut config = collections::HashMap::new();
		for entry in &node.entries {
			let key = entry.key.text().to_string();
			let value = entry.value.value().to_string();
			if key == "method" {
				method_str = value;
			} else {
				config.insert(key, value);
			}
		}
		return Ok(PhysicalPlan::CreateAuthentication(nodes::security::CreateAuthenticationNode {
			user: self.interner.intern_fragment(&node.user),
			method: Fragment::internal(&method_str),
			config,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_drop_authentication(
		&mut self,
		node: logical::security::DropAuthenticationNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::DropAuthentication(nodes::security::DropAuthenticationNode {
			user: self.interner.intern_fragment(&node.user),
			method: self.interner.intern_fragment(&node.method),
			if_exists: node.if_exists,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_create_policy(
		&mut self,
		rx: &mut Transaction<'_>,
		node: logical::security::CreatePolicyNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let name = node.name.map(|n| self.interner.intern_fragment(&n));
		let target_type = node.target_type.as_str().to_string();
		let (scope_namespace, scope_object) = match &node.scope {
			AstPolicyScope::Specific(segments) => {
				if segments.len() >= 2 {
					let seg_strs: Vec<&str> = segments.iter().map(|s| s.text()).collect();
					let full_path = seg_strs.join("::");
					let parent_segs = &seg_strs[..seg_strs.len() - 1];
					let parent_path = parent_segs.join("::");
					let ns_fragment = self.interner.intern_fragment(&segments[0]);
					if self.catalog.find_namespace_by_segments(rx, &seg_strs)?.is_some() {
						(Some(ns_fragment.with_text(&full_path)), None)
					} else if self.catalog.find_namespace_by_segments(rx, parent_segs)?.is_some() {
						(
							Some(ns_fragment.with_text(&parent_path)),
							Some(self
								.interner
								.intern_fragment(&segments[segments.len() - 1])),
						)
					} else {
						return_error!(namespace_not_found(
							ns_fragment.with_text(&full_path),
							&full_path,
						));
					}
				} else if segments.len() == 1 {
					(Some(self.interner.intern_fragment(&segments[0])), None)
				} else {
					(None, None)
				}
			}
			AstPolicyScope::NamespaceWide(ns) => (Some(self.interner.intern_fragment(ns)), None),
			AstPolicyScope::Global => (None, None),
		};
		let operations = node
			.operations
			.iter()
			.map(|op| nodes::security::PolicyOperationNode {
				operation: op.operation.text().to_string(),
				body_source: op.body_source.clone(),
			})
			.collect();
		return Ok(PhysicalPlan::CreatePolicy(nodes::security::CreatePolicyNode {
			name,
			target_type,
			scope_namespace,
			scope_object,
			operations,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_alter_policy(
		&mut self,
		node: logical::security::AlterPolicyNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let enable = node.action == AstAlterPolicyAction::Enable;
		return Ok(PhysicalPlan::AlterPolicy(nodes::security::AlterPolicyNode {
			target_type: node.target_type.as_str().to_string(),
			name: self.interner.intern_fragment(&node.name),
			enable,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_drop_policy(
		&mut self,
		node: logical::security::DropPolicyNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::DropPolicy(nodes::security::DropPolicyNode {
			target_type: node.target_type.as_str().to_string(),
			name: self.interner.intern_fragment(&node.name),
			if_exists: node.if_exists,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_create_authentication_method(
		&mut self,
		node: logical::security::CreateAuthenticationMethodNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::CreateAuthenticationMethod(nodes::security::CreateAuthenticationMethodNode {
			name: self.interner.intern_fragment(&node.name),
			ttl: node.ttl,
			promote_guest: node.promote_guest,
			properties: node.properties,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_alter_authentication_method(
		&mut self,
		node: logical::security::AlterAuthenticationMethodNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::AlterAuthenticationMethod(nodes::security::AlterAuthenticationMethodNode {
			name: self.interner.intern_fragment(&node.name),
			ttl: node.ttl,
			promote_guest: node.promote_guest,
			properties: node.properties,
		}));
	}

	#[inline(never)]
	pub(crate) fn compile_drop_authentication_method(
		&mut self,
		node: logical::security::DropAuthenticationMethodNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::DropAuthenticationMethod(nodes::security::DropAuthenticationMethodNode {
			name: self.interner.intern_fragment(&node.name),
			if_exists: node.if_exists,
		}));
	}
}
