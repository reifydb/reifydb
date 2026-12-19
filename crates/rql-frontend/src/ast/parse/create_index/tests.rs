// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;
use reifydb_core::{common::IndexType, sort::SortDirection};

use crate::ast::{
	ast::{Ast, column::AstCreateIndex, create::AstCreate},
	parse::Parser,
	tokenize,
};

#[test]
fn test_create_index() {
	let bump = Bump::new();
	let source = r#"create index idx_email on test::users {email}"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Index(AstCreateIndex {
			index_type,
			index,
			columns,
			filters,
			..
		}) => {
			assert_eq!(*index_type, IndexType::Index);
			assert_eq!(index.name.text(), "idx_email");
			assert_eq!(index.namespace[0].text(), "test");
			assert_eq!(index.table.text(), "users");
			assert_eq!(columns.len(), 1);
			assert_eq!(columns[0].column.name.text(), "email");
			assert!(columns[0].order.is_none());
			assert_eq!(filters.len(), 0);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_unique_index() {
	let bump = Bump::new();
	let source = r#"create unique index idx_email on test::users {email}"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Index(AstCreateIndex {
			index_type,
			index,
			columns,
			filters,
			..
		}) => {
			assert_eq!(*index_type, IndexType::Unique);
			assert_eq!(index.name.text(), "idx_email");
			assert_eq!(index.namespace[0].text(), "test");
			assert_eq!(index.table.text(), "users");
			assert_eq!(columns.len(), 1);
			assert_eq!(columns[0].column.name.text(), "email");
			assert_eq!(filters.len(), 0);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_composite_index() {
	let bump = Bump::new();
	let source = r#"create index idx_name on test::users {last_name, first_name}"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Index(AstCreateIndex {
			columns,
			filters,
			..
		}) => {
			assert_eq!(columns.len(), 2);
			assert_eq!(columns[0].column.name.text(), "last_name");
			assert_eq!(columns[1].column.name.text(), "first_name");
			assert_eq!(filters.len(), 0);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_index_with_ordering() {
	let bump = Bump::new();
	let source = r#"create index idx_status on test::users {created_at:desc, status:asc}"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Index(AstCreateIndex {
			columns,
			filters,
			..
		}) => {
			assert_eq!(columns.len(), 2);
			assert_eq!(columns[0].column.name.text(), "created_at");
			assert_eq!(columns[0].order, Some(SortDirection::Desc));
			assert_eq!(columns[1].column.name.text(), "status");
			assert_eq!(columns[1].order, Some(SortDirection::Asc));
			assert_eq!(filters.len(), 0);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_index_with_single_filter() {
	let bump = Bump::new();
	let source = r#"create index idx_active_email on test::users {email} filter active == true"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Index(AstCreateIndex {
			columns,
			filters,
			..
		}) => {
			assert_eq!(columns.len(), 1);
			assert_eq!(columns[0].column.name.text(), "email");
			assert_eq!(filters.len(), 1);
			assert!(matches!(*filters[0], Ast::Infix(_)));
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_index_with_multiple_filters() {
	let bump = Bump::new();
	let source = r#"create index idx_filtered on test::users {email} filter active == true filter age > 18 filter country == "US""#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Index(AstCreateIndex {
			columns,
			filters,
			..
		}) => {
			assert_eq!(columns.len(), 1);
			assert_eq!(columns[0].column.name.text(), "email");
			assert_eq!(filters.len(), 3);
			assert!(matches!(*filters[0], Ast::Infix(_)));
			assert!(matches!(*filters[1], Ast::Infix(_)));
			assert!(matches!(*filters[2], Ast::Infix(_)));
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_index_with_filters_and_map() {
	let bump = Bump::new();
	let source = r#"create index idx_comptokenize on test::users {email} filter active == true filter age > 18 map email"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Index(AstCreateIndex {
			columns,
			filters,
			map,
			..
		}) => {
			assert_eq!(columns.len(), 1);
			assert_eq!(columns[0].column.name.text(), "email");
			assert_eq!(filters.len(), 2);
			assert!(matches!(*filters[0], Ast::Infix(_)));
			assert!(matches!(*filters[1], Ast::Infix(_)));
			assert!(map.is_some());
		}
		_ => unreachable!(),
	}
}
