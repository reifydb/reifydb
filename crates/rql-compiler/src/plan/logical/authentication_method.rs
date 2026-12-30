// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_rql_plan::{
	logical::{
		LogicalPlan,
		security::{
			AlterAuthenticationMethodNode, CreateAuthenticationMethodNode, DropAuthenticationMethodNode,
		},
	},
	nodes::security::AlterMethodTtl,
};
use reifydb_rql_syntax::{
	ast::ast::{
		identity::{
			AstAlterAuthenticationMethod, AstAuthenticationMethodSetting, AstCreateAuthenticationMethod,
			AstDropAuthenticationMethod,
		},
		token::AstToken,
	},
	token::{
		keyword::FOREVER,
		token::{Literal, TokenKind},
	},
};
use reifydb_value::{error::ValueError, value::duration::Duration};

use crate::{
	duration::{DurationBound, compile_duration},
	plan::logical::Compiler,
};

impl Compiler {
	pub(crate) fn compile_create_authentication_method(
		&self,
		ast: AstCreateAuthenticationMethod,
	) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::CreateAuthenticationMethod(CreateAuthenticationMethodNode {
			name: ast.name.to_owned(),
			ttl: compile_method_ttl(&ast.ttl)?,
			promote_guest: ast.promote_guest.as_ref().is_some_and(is_true),
			properties: compile_method_properties(&ast.settings),
		}))
	}

	pub(crate) fn compile_alter_authentication_method(
		&self,
		ast: AstAlterAuthenticationMethod,
	) -> Result<LogicalPlan, ValueError> {
		let ttl = match &ast.ttl {
			Some(token) => AlterMethodTtl::Set(compile_method_ttl(token)?),
			None => AlterMethodTtl::Keep,
		};

		Ok(LogicalPlan::AlterAuthenticationMethod(AlterAuthenticationMethodNode {
			name: ast.name.to_owned(),
			ttl,
			promote_guest: ast.promote_guest.as_ref().map(is_true),
			properties: compile_method_properties(&ast.settings),
		}))
	}

	pub(crate) fn compile_drop_authentication_method(
		&self,
		ast: AstDropAuthenticationMethod,
	) -> Result<LogicalPlan, ValueError> {
		Ok(LogicalPlan::DropAuthenticationMethod(DropAuthenticationMethodNode {
			name: ast.name.to_owned(),
			if_exists: ast.if_exists,
		}))
	}
}

fn compile_method_ttl(token: &AstToken) -> Result<Option<Duration>, ValueError> {
	if token.fragment.text() == FOREVER {
		return Ok(None);
	}
	compile_duration(token, DurationBound::Positive, "'ttl'").map(Some)
}

fn is_true(token: &AstToken) -> bool {
	token.kind == TokenKind::Literal(Literal::True)
}

fn compile_method_properties(settings: &[AstAuthenticationMethodSetting]) -> BTreeMap<String, String> {
	settings.iter().map(|s| (s.key.text().to_string(), s.value.text().to_string())).collect()
}
