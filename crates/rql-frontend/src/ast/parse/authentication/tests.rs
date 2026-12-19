// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use crate::{
	ast::{
		ast::{Ast, alter::AstAlter, create::AstCreate, drop::AstDrop},
		parse::Parser,
	},
	bump::Bump,
	token::tokenize,
};

#[test]
fn test_create_authentication_password() {
	let bump = Bump::new();
	let source = "CREATE AUTHENTICATION FOR alice { method: password; password: 'secret' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Authentication(auth) = &**create else {
		panic!("expected CreateAuthentication")
	};
	assert_eq!(auth.user.text(), "alice");
	assert_eq!(auth.entries.len(), 2);
	assert_eq!(auth.entries[0].key.text(), "method");
	assert_eq!(auth.entries[1].key.text(), "password");
}

#[test]
fn test_create_authentication_token() {
	let bump = Bump::new();
	let source = "CREATE AUTHENTICATION FOR alice { method: token }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	assert_eq!(stmts.len(), 1);
	let node = stmts[0].nodes.first().unwrap();
	let Ast::Create(create) = node else {
		panic!("not create")
	};
	let AstCreate::Authentication(auth) = &**create else {
		panic!("expected CreateAuthentication")
	};
	assert_eq!(auth.user.text(), "alice");
	assert_eq!(auth.entries.len(), 1);
	assert_eq!(auth.entries[0].key.text(), "method");
}

#[test]
fn test_drop_authentication() {
	let bump = Bump::new();
	let source = "DROP AUTHENTICATION FOR alice { method: password }";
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
	let AstDrop::Authentication(auth) = drop else {
		panic!("expected DropAuthentication")
	};
	assert_eq!(auth.user.text(), "alice");
	assert!(!auth.if_exists);
	assert_eq!(auth.method.text(), "password");
}

#[test]
fn test_drop_authentication_if_exists() {
	let bump = Bump::new();
	let source = "DROP AUTHENTICATION IF EXISTS FOR alice { method: token }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let node = stmts[0].nodes.first().unwrap();
	let drop = match node {
		Ast::Drop(d) => d,
		_ => panic!("expected Drop"),
	};
	let AstDrop::Authentication(auth) = drop else {
		panic!("expected DropAuthentication")
	};
	assert_eq!(auth.user.text(), "alice");
	assert!(auth.if_exists);
}

fn parse_error(source: &str) -> String {
	let bump = Bump::new();
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let err = parser.parse().unwrap_err().diagnostic();
	format!("{} {}", err.code, err.message)
}

#[test]
fn create_method_keeps_ttl_promote_guest_and_unquoted_settings() {
	let bump = Bump::new();
	let source = "CREATE AUTHENTICATION METHOD github WITH { ttl: 30d, promote_guest: true, client_id: 'abc', redirect_uri: 'https://app/cb' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let Ast::Create(create) = stmts[0].nodes.first().unwrap() else {
		panic!("not create")
	};
	let AstCreate::AuthenticationMethod(method) = &**create else {
		panic!("expected CreateAuthenticationMethod")
	};

	assert_eq!(method.name.text(), "github");
	assert_eq!(method.ttl.fragment.text(), "30d");
	assert_eq!(method.promote_guest.as_ref().unwrap().fragment.text(), "true");
	let settings: Vec<(&str, &str)> = method.settings.iter().map(|s| (s.key.text(), s.value.text())).collect();
	assert_eq!(settings, vec![("client_id", "abc"), ("redirect_uri", "https://app/cb")]);
}

#[test]
fn create_method_accepts_forever() {
	let bump = Bump::new();
	let source = "CREATE AUTHENTICATION METHOD token WITH { ttl: forever }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let Ast::Create(create) = stmts[0].nodes.first().unwrap() else {
		panic!("not create")
	};
	let AstCreate::AuthenticationMethod(method) = &**create else {
		panic!("expected CreateAuthenticationMethod")
	};

	assert_eq!(method.ttl.fragment.text(), "forever");
	assert!(method.promote_guest.is_none());
	assert!(method.settings.is_empty());
}

#[test]
fn create_method_without_ttl_is_refused() {
	let err = parse_error("CREATE AUTHENTICATION METHOD github WITH { client_id: 'x' }");
	assert!(err.contains("'ttl' is required"), "{err}");
}

#[test]
fn alter_method_may_omit_ttl() {
	let bump = Bump::new();
	let source = "ALTER AUTHENTICATION METHOD github WITH { redirect_uri: 'y' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let Ast::Alter(alter) = stmts[0].nodes.first().unwrap() else {
		panic!("not alter")
	};
	let AstAlter::AuthenticationMethod(method) = &**alter else {
		panic!("expected AlterAuthenticationMethod")
	};

	assert_eq!(method.name.text(), "github");
	assert!(method.ttl.is_none());
	assert_eq!(method.settings.len(), 1);
	assert_eq!(method.settings[0].key.text(), "redirect_uri");
}

#[test]
fn drop_method_with_and_without_if_exists() {
	for (source, expected) in
		[("DROP AUTHENTICATION METHOD github", false), ("DROP AUTHENTICATION METHOD IF EXISTS github", true)]
	{
		let bump = Bump::new();
		let shared_source: Arc<str> = Arc::from(source);
		let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
		let mut parser = Parser::new(&bump, source, tokens);
		let stmts = parser.parse().unwrap();
		let Ast::Drop(drop) = stmts[0].nodes.first().unwrap() else {
			panic!("not drop")
		};
		let AstDrop::AuthenticationMethod(method) = drop else {
			panic!("expected DropAuthenticationMethod for {source}")
		};
		assert_eq!(method.name.text(), "github");
		assert_eq!(method.if_exists, expected, "{source}");
	}
}

#[test]
fn a_setting_given_twice_is_refused() {
	let err = parse_error("CREATE AUTHENTICATION METHOD token WITH { ttl: 1h, ttl: 2h }");
	assert!(err.starts_with("QUERY_009"), "{err}");
}

#[test]
fn an_unquoted_provider_setting_is_refused() {
	let err = parse_error("CREATE AUTHENTICATION METHOD github WITH { ttl: 1h, client_id: abc }");
	assert!(err.contains("expected string literal for 'client_id'"), "{err}");
}

#[test]
fn an_unknown_setting_reaches_the_provider_check() {
	let bump = Bump::new();
	let source = "CREATE AUTHENTICATION METHOD github WITH { ttl: 1h, scope: 'x' }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let Ast::Create(create) = stmts[0].nodes.first().unwrap() else {
		panic!("not create")
	};
	let AstCreate::AuthenticationMethod(method) = &**create else {
		panic!("expected CreateAuthenticationMethod")
	};
	assert_eq!(method.settings[0].key.text(), "scope");
}

#[test]
fn the_method_word_is_case_insensitive() {
	let bump = Bump::new();
	let source = "create authentication method token with { ttl: forever }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let stmts = parser.parse().unwrap();
	let Ast::Create(create) = stmts[0].nodes.first().unwrap() else {
		panic!("not create")
	};
	assert!(matches!(&**create, AstCreate::AuthenticationMethod(_)));
}
