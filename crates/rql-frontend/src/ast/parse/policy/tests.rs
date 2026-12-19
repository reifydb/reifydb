// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{
			Ast,
			alter::AstAlter,
			create::AstCreate,
			drop::AstDrop,
			identity::{AstAlterPolicyAction, AstPolicyScope, AstPolicyTargetType},
		},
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
	let shared_source: Arc<str> = Arc::from(src);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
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
	let shared_source: Arc<str> = Arc::from(src);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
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
	let shared_source: Arc<str> = Arc::from(src);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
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
	let shared_source: Arc<str> = Arc::from(src);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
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
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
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
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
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

#[test]
fn test_create_durable_subscription_policy() {
	let bump = Bump::new();
	let src = r#"create durable subscription policy orders_connect on app::orders {
    connect: { filter { $identity.name == "alice" } }
}"#;
	let shared_source: Arc<str> = Arc::from(src);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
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
	assert_eq!(policy.target_type, AstPolicyTargetType::DurableSubscription);
	assert_eq!(policy.target_type.as_str(), "durable subscription");
	assert_eq!(policy.name.unwrap().text(), "orders_connect");
	let AstPolicyScope::Specific(segments) = &policy.scope else {
		panic!("expected Specific scope")
	};
	let segments: Vec<&str> = segments.iter().map(|s| s.text()).collect();
	assert_eq!(segments, vec!["app", "orders"]);
	assert_eq!(policy.operations.len(), 1);
	assert_eq!(policy.operations[0].operation.text(), "connect");
	assert_eq!(policy.operations[0].body_source, r#"filter { $identity.name == "alice" }"#);
}

#[test]
fn test_create_durable_subscription_policy_upper_case() {
	let bump = Bump::new();
	let src = "CREATE DURABLE SUBSCRIPTION POLICY p { connect: { filter { true } } }";
	let shared_source: Arc<str> = Arc::from(src);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, src, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Policy(policy) = &**create else {
		panic!("expected Policy")
	};
	assert_eq!(policy.target_type, AstPolicyTargetType::DurableSubscription);
	assert_eq!(policy.name.unwrap().text(), "p");
	assert!(matches!(policy.scope, AstPolicyScope::Global));
}

#[test]
fn test_create_durable_policy_without_subscription_is_rejected() {
	let bump = Bump::new();
	let src = "create durable policy p { connect: { filter { true } } }";
	let shared_source: Arc<str> = Arc::from(src);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, src, tokens);
	assert!(parser.parse().is_err());
}

#[test]
fn test_alter_durable_subscription_policy() {
	for (src, action) in [
		("alter durable subscription policy orders_connect disable", AstAlterPolicyAction::Disable),
		("ALTER DURABLE SUBSCRIPTION POLICY orders_connect ENABLE", AstAlterPolicyAction::Enable),
	] {
		let bump = Bump::new();
		let shared_source: Arc<str> = Arc::from(src);
		let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
		let mut parser = Parser::new(&bump, src, tokens);
		let stmts = parser.parse().unwrap();
		let node = stmts[0].nodes.first().unwrap();
		let Ast::Alter(alter) = node else {
			panic!("not alter")
		};
		let AstAlter::Policy(policy) = &**alter else {
			panic!("expected Policy")
		};
		assert_eq!(policy.target_type, AstPolicyTargetType::DurableSubscription);
		assert_eq!(policy.name.text(), "orders_connect");
		assert_eq!(policy.action, action);
	}
}

#[test]
fn test_alter_durable_policy_without_subscription_is_rejected() {
	let bump = Bump::new();
	let src = "alter durable policy p disable";
	let shared_source: Arc<str> = Arc::from(src);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, src, tokens);
	assert!(parser.parse().is_err());
}

#[test]
fn test_drop_durable_subscription_policy() {
	let bump = Bump::new();
	let source = "drop durable subscription policy orders_connect";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Drop(AstDrop::Policy(sp)) = node else {
		panic!("expected drop Policy")
	};
	assert_eq!(sp.target_type, AstPolicyTargetType::DurableSubscription);
	assert_eq!(sp.name.text(), "orders_connect");
	assert!(!sp.if_exists);
}

#[test]
fn test_drop_durable_subscription_policy_if_exists() {
	let bump = Bump::new();
	let source = "DROP DURABLE SUBSCRIPTION POLICY IF EXISTS orders_connect";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Drop(AstDrop::Policy(sp)) = node else {
		panic!("expected drop Policy")
	};
	assert_eq!(sp.target_type, AstPolicyTargetType::DurableSubscription);
	assert_eq!(sp.name.text(), "orders_connect");
	assert!(sp.if_exists);
}

#[test]
fn test_drop_durable_policy_without_subscription_is_rejected() {
	let bump = Bump::new();
	let source = "drop durable policy p";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	assert!(parser.parse().is_err());
}
