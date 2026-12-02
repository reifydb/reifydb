// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{Ast, create::AstCreate, drop::AstDrop, identity::AstPolicyTargetType},
		parse::Parser,
	},
	token::tokenize,
};

#[test]
fn test_create_table_policy() {
	let bump = Bump::new();
	let src = r#"CREATE TABLE POLICY tenant_isolation ON app::projects {
    from: { filter { org_id == $identity.org_id } }
}"#;
	let tokens = tokenize(&bump, src).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, src, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Policy(policy) = &**create else {
		panic!("expected Policy")
	};
	assert_eq!(policy.target_type, AstPolicyTargetType::Table);
	assert_eq!(policy.name.unwrap().text(), "tenant_isolation");
	assert_eq!(policy.operations.len(), 1);
	assert_eq!(policy.operations[0].operation.text(), "from");
	assert_eq!(policy.operations[0].body_source, "filter { org_id == $identity.org_id }");
}

#[test]
fn test_create_namespace_policy() {
	let bump = Bump::new();
	let src = r#"CREATE NAMESPACE POLICY finance_access ON finance {
    from: { filter { true } }
}"#;
	let tokens = tokenize(&bump, src).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, src, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Policy(policy) = &**create else {
		panic!("expected Policy")
	};
	assert_eq!(policy.target_type, AstPolicyTargetType::Namespace);
	assert_eq!(policy.name.unwrap().text(), "finance_access");
}

#[test]
fn test_create_session_policy() {
	let bump = Bump::new();
	let src = r#"CREATE SESSION POLICY session_control {
    query: { filter { true } }
}"#;
	let tokens = tokenize(&bump, src).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, src, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Policy(policy) = &**create else {
		panic!("expected Policy")
	};
	assert_eq!(policy.target_type, AstPolicyTargetType::Session);
}

#[test]
fn test_create_procedure_policy() {
	let bump = Bump::new();
	let src = r#"CREATE PROCEDURE POLICY ON finance::close_quarter {
    execute: { filter { true } }
}"#;
	let tokens = tokenize(&bump, src).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, src, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Policy(policy) = &**create else {
		panic!("expected Policy")
	};
	assert_eq!(policy.target_type, AstPolicyTargetType::Procedure);
	assert!(policy.name.is_none());
}

#[test]
fn test_drop_table_policy() {
	let bump = Bump::new();
	let source = "DROP TABLE POLICY tenant_isolation";
	let tokens = tokenize(&bump, source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let drop = match node {
		Ast::Drop(d) => d,
		_ => panic!("expected Drop"),
	};
	let AstDrop::Policy(sp) = drop else {
		panic!("expected Policy")
	};
	assert_eq!(sp.target_type, AstPolicyTargetType::Table);
	assert_eq!(sp.name.text(), "tenant_isolation");
	assert!(!sp.if_exists);
}

#[test]
fn test_drop_table_policy_if_exists() {
	let bump = Bump::new();
	let source = "DROP TABLE POLICY IF EXISTS tenant_isolation";
	let tokens = tokenize(&bump, source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let drop = match node {
		Ast::Drop(d) => d,
		_ => panic!("expected Drop"),
	};
	let AstDrop::Policy(sp) = drop else {
		panic!("expected Policy")
	};
	assert!(sp.if_exists);
}
