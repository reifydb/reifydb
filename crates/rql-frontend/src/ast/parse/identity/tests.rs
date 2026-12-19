// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::value::identity::IdentityKind;

use crate::{
	ast::{
		ast::{Ast, alter::AstAlter, column::AstType, create::AstCreate, drop::AstDrop},
		parse::Parser,
	},
	bump::Bump,
	token::tokenize,
};

#[test]
fn test_create_user() {
	let bump = Bump::new();
	let source = "CREATE USER alice";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Identity(identity) = &**create else {
		panic!("expected CreateIdentity")
	};
	assert_eq!(identity.name.text(), "alice");
	assert!(identity.entries.is_empty());
}

#[test]
fn test_create_user_yields_user_kind() {
	let bump = Bump::new();
	let source = "CREATE USER alice";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Identity(identity) = &**create else {
		panic!("expected CreateIdentity")
	};
	assert_eq!(identity.kind, IdentityKind::User);
}

#[test]
fn test_create_service() {
	let bump = Bump::new();
	let source = "CREATE SERVICE probe_a";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Identity(identity) = &**create else {
		panic!("expected CreateIdentity")
	};
	assert_eq!(identity.name.text(), "probe_a");
	assert_eq!(identity.kind, IdentityKind::Service);
	assert!(identity.entries.is_empty());
}

#[test]
fn test_create_service_with_attribute_body() {
	let bump = Bump::new();
	let source = "CREATE SERVICE probe_a { org_id: 'acme' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Identity(identity) = &**create else {
		panic!("expected CreateIdentity")
	};
	assert_eq!(identity.kind, IdentityKind::Service);
	assert_eq!(identity.entries.len(), 1);
	assert_eq!(identity.entries[0].key.text(), "org_id");
}

#[test]
fn test_service_arm_does_not_disturb_user_dispatch() {
	let bump = Bump::new();
	for (source, expected) in
		[("CREATE USER alice", IdentityKind::User), ("CREATE SERVICE probe_a", IdentityKind::Service)]
	{
		let shared_source: Arc<str> = Arc::from(source);
		let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
		let mut parser = Parser::new(&bump, source, tokens);
		let stmts = parser.parse().unwrap();
		let node = stmts[0].nodes.first().unwrap();
		let Ast::Create(create) = node else {
			panic!("not create")
		};
		let AstCreate::Identity(identity) = &**create else {
			panic!("expected CreateIdentity for {source}")
		};
		assert_eq!(identity.kind, expected, "wrong kind for {source}");
	}

	let source = "CREATE USER ATTRIBUTE org_id: utf8";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	assert!(
		matches!(node, Ast::Create(create) if matches!(**create, AstCreate::IdentityAttribute(_))),
		"CREATE USER ATTRIBUTE must still reach the attribute parser"
	);
}

#[test]
fn test_create_user_with_attribute_body() {
	let bump = Bump::new();
	let source = "CREATE USER alice { org_id: 'acme' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Identity(identity) = &**create else {
		panic!("expected CreateIdentity")
	};
	assert_eq!(identity.name.text(), "alice");
	assert_eq!(identity.entries.len(), 1);
	assert_eq!(identity.entries[0].key.text(), "org_id");
}

#[test]
fn test_create_user_with_two_attribute_body() {
	let bump = Bump::new();
	let source = "CREATE USER alice { org_id: 'acme'; tier: 'pro' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Identity(identity) = &**create else {
		panic!("expected CreateIdentity")
	};
	assert_eq!(identity.entries.len(), 2);
	assert_eq!(identity.entries[0].key.text(), "org_id");
	assert_eq!(identity.entries[1].key.text(), "tier");
}

#[test]
fn test_alter_user_with_attribute_body() {
	let bump = Bump::new();
	let source = "ALTER USER alice { org_id: 'acme' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Alter(alter) = node else {
		panic!("not alter")
	};
	let AstAlter::Identity(identity) = &**alter else {
		panic!("expected AlterIdentity")
	};
	assert_eq!(identity.name.text(), "alice");
	assert_eq!(identity.entries.len(), 1);
	assert_eq!(identity.entries[0].key.text(), "org_id");
}

#[test]
fn test_alter_user_with_two_attribute_body() {
	let bump = Bump::new();
	let source = "ALTER USER alice { org_id: 'acme'; tier: 'pro' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Alter(alter) = node else {
		panic!("not alter")
	};
	let AstAlter::Identity(identity) = &**alter else {
		panic!("expected AlterIdentity")
	};
	assert_eq!(identity.entries.len(), 2);
	assert_eq!(identity.entries[0].key.text(), "org_id");
	assert_eq!(identity.entries[1].key.text(), "tier");
}

#[test]
fn test_alter_user_without_body_is_rejected() {
	let bump = Bump::new();
	let source = "ALTER USER alice";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	assert!(parser.parse().is_err());
}

#[test]
fn test_alter_user_without_name_is_rejected() {
	let bump = Bump::new();
	let source = "ALTER USER { org_id: 'acme' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	assert!(parser.parse().is_err());
}

#[test]
fn test_create_role() {
	let bump = Bump::new();
	let source = "CREATE ROLE analyst";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Role(role) = &**create else {
		panic!("expected CreateRole")
	};
	assert_eq!(role.name.text(), "analyst");
}

#[test]
fn test_drop_user() {
	let bump = Bump::new();
	let source = "DROP USER alice";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let drop = match node {
		Ast::Drop(d) => d,
		_ => panic!("expected Drop"),
	};
	let AstDrop::Identity(identity) = drop else {
		panic!("expected DropIdentity")
	};
	assert_eq!(identity.name.text(), "alice");
	assert!(!identity.if_exists);
}

#[test]
fn test_drop_user_if_exists() {
	let bump = Bump::new();
	let source = "DROP USER IF EXISTS alice";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let drop = match node {
		Ast::Drop(d) => d,
		_ => panic!("expected Drop"),
	};
	let AstDrop::Identity(identity) = drop else {
		panic!("expected DropIdentity")
	};
	assert_eq!(identity.name.text(), "alice");
	assert!(identity.if_exists);
}

#[test]
fn test_create_user_attribute() {
	let bump = Bump::new();
	let source = "CREATE USER ATTRIBUTE org_id: utf8";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::IdentityAttribute(attribute) = &**create else {
		panic!("expected CreateIdentityAttribute")
	};
	assert_eq!(attribute.name.text(), "org_id");
	let AstType::Named(ty) = &attribute.value_type else {
		panic!("expected named type")
	};
	assert_eq!(ty.text(), "utf8");
}

#[test]
fn test_create_user_attribute_lowercase() {
	let bump = Bump::new();
	let source = "create user attribute org_id: int32";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::IdentityAttribute(attribute) = &**create else {
		panic!("expected CreateIdentityAttribute")
	};
	assert_eq!(attribute.name.text(), "org_id");
	let AstType::Named(ty) = &attribute.value_type else {
		panic!("expected named type")
	};
	assert_eq!(ty.text(), "int32");
}

#[test]
fn test_drop_user_attribute() {
	let bump = Bump::new();
	let source = "DROP USER ATTRIBUTE org_id";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let drop = match node {
		Ast::Drop(d) => d,
		_ => panic!("expected Drop"),
	};
	let AstDrop::IdentityAttribute(attribute) = drop else {
		panic!("expected DropIdentityAttribute")
	};
	assert_eq!(attribute.name.text(), "org_id");
	assert!(!attribute.if_exists);
}

#[test]
fn test_drop_user_attribute_if_exists() {
	let bump = Bump::new();
	let source = "DROP USER ATTRIBUTE IF EXISTS org_id";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let drop = match node {
		Ast::Drop(d) => d,
		_ => panic!("expected Drop"),
	};
	let AstDrop::IdentityAttribute(attribute) = drop else {
		panic!("expected DropIdentityAttribute")
	};
	assert_eq!(attribute.name.text(), "org_id");
	assert!(attribute.if_exists);
}

#[test]
fn test_create_user_still_parses_as_identity() {
	let bump = Bump::new();
	let source = "CREATE USER alice";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	assert!(matches!(node, Ast::Create(create) if matches!(**create, AstCreate::Identity(_))));
}

#[test]
fn test_drop_user_still_parses_as_identity() {
	let bump = Bump::new();
	for source in ["DROP USER alice", "DROP USER IF EXISTS alice"] {
		let shared_source: Arc<str> = Arc::from(source);
		let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
		let mut parser = Parser::new(&bump, source, tokens);
		let stmts = parser.parse().unwrap();
		let node = stmts[0].nodes.first().unwrap();
		let drop = match node {
			Ast::Drop(d) => d,
			_ => panic!("expected Drop"),
		};
		assert!(matches!(drop, AstDrop::Identity(_)), "source {source:?} must drop an identity");
	}
}

#[test]
fn test_drop_role() {
	let bump = Bump::new();
	let source = "DROP ROLE analyst";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let drop = match node {
		Ast::Drop(d) => d,
		_ => panic!("expected Drop"),
	};
	let AstDrop::Role(role) = drop else {
		panic!("expected DropRole")
	};
	assert_eq!(role.name.text(), "analyst");
	assert!(!role.if_exists);
}
