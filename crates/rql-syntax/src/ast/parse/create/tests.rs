// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::error::ValueError;

use crate::{
	ast::{
		ast::{
			Ast,
			column::{AstColumnProperty, AstType},
			create::AstCreate,
			create_object::{
				AstCreateDictionary, AstCreateNamespace, AstCreateQueue, AstCreateRingBuffer,
				AstCreateSeries, AstCreateSumType, AstCreateTable, AstPartitionColumn,
				AstPartitionForm, AstQueueDispatch,
			},
			create_view::{AstCreateDeferredView, AstCreateTransactionalView},
		},
		parse::Parser,
	},
	token::tokenize,
};

const WINDOWED_VIEW_GROUP_STORAGE_AS: &str = "as { from ns::t window tumbling { c: math::count(a) } }";
const QUEUE_VIEW_AS: &str = "as { from ns::t }";

#[test]
fn test_create_namespace() {
	let source = "CREATE NAMESPACE REIFYDB";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Namespace(AstCreateNamespace {
			namespace,
			if_not_exists,
			..
		}) => {
			assert_eq!(namespace.segments[0].text(), "REIFYDB");
			assert!(!if_not_exists);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_namespace_with_hyphen() {
	let source = "CREATE NAMESPACE my-namespace";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Namespace(AstCreateNamespace {
			namespace,
			if_not_exists,
			..
		}) => {
			assert_eq!(namespace.segments[0].text(), "my-namespace");
			assert!(!if_not_exists);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_namespace_if_not_exists() {
	let source = "CREATE NAMESPACE IF NOT EXISTS my_namespace";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Namespace(AstCreateNamespace {
			namespace,
			if_not_exists,
			..
		}) => {
			assert_eq!(namespace.segments[0].text(), "my_namespace");
			assert!(if_not_exists);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_namespace_if_not_exists_with_hyphen() {
	let source = "CREATE NAMESPACE IF NOT EXISTS my-test-namespace";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Namespace(AstCreateNamespace {
			namespace,
			if_not_exists,
			..
		}) => {
			assert_eq!(namespace.segments[0].text(), "my-test-namespace");
			assert!(if_not_exists);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_namespace_if_not_exists_with_backtick() {
	let source = "CREATE NAMESPACE IF NOT EXISTS `my-namespace`";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Namespace(AstCreateNamespace {
			namespace,
			if_not_exists,
			..
		}) => {
			assert_eq!(namespace.segments[0].text(), "my-namespace");
			assert!(if_not_exists);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_namespace_name_if_not_exists() {
	let source = "CREATE NAMESPACE my_namespace IF NOT EXISTS";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Namespace(AstCreateNamespace {
			namespace,
			if_not_exists,
			..
		}) => {
			assert_eq!(namespace.segments[0].text(), "my_namespace");
			assert!(if_not_exists);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_namespace_name_if_not_exists_with_hyphen() {
	let source = "CREATE NAMESPACE my-test-namespace IF NOT EXISTS";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Namespace(AstCreateNamespace {
			namespace,
			if_not_exists,
			..
		}) => {
			assert_eq!(namespace.segments[0].text(), "my-test-namespace");
			assert!(if_not_exists);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_namespace_name_if_not_exists_with_backtick() {
	let source = "CREATE NAMESPACE `my-namespace` IF NOT EXISTS";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Namespace(AstCreateNamespace {
			namespace,
			if_not_exists,
			..
		}) => {
			assert_eq!(namespace.segments[0].text(), "my-namespace");
			assert!(if_not_exists);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_table_with_hyphen() {
	let source = "CREATE TABLE my-shape::my-table { id: Int32 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Table(AstCreateTable {
			table,
			..
		}) => {
			assert_eq!(table.namespace[0].text(), "my-shape");
			assert_eq!(table.name.text(), "my-table");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_ringbuffer_with_hyphen() {
	let source = "CREATE RINGBUFFER my-ns::my-buffer { id: Int32 } WITH { capacity: 100 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::RingBuffer(AstCreateRingBuffer {
			ringbuffer,
			capacity,
			..
		}) => {
			assert_eq!(ringbuffer.namespace[0].text(), "my-ns");
			assert_eq!(ringbuffer.name.text(), "my-buffer");
			assert_eq!(*capacity, 100);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_dictionary_with_hyphen() {
	let source = "CREATE DICTIONARY my-dict FOR Text AS Int32";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Dictionary(AstCreateDictionary {
			dictionary,
			..
		}) => {
			assert_eq!(dictionary.name.text(), "my-dict");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_table_with_hyphenated_columns() {
	let source = "CREATE TABLE test::user-data { user-id: Int32, user-name: Text }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Table(AstCreateTable {
			table,
			columns,
			..
		}) => {
			assert_eq!(table.name.text(), "user-data");
			assert_eq!(columns.len(), 2);
			assert_eq!(columns[0].name.text(), "user-id");
			assert_eq!(columns[1].name.text(), "user-name");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_namespace_with_backtick() {
	let source = "CREATE NAMESPACE `my-namespace`";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Namespace(AstCreateNamespace {
			namespace,
			..
		}) => {
			assert_eq!(namespace.segments[0].text(), "my-namespace");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_series() {
	let source = r#"
            create series test::metrics{ts: datetime, value: Int16} WITH { key: ts }
        "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Series(AstCreateSeries {
			series,
			columns,
			key,
			..
		}) => {
			assert_eq!(series.namespace[0].text(), "test");
			assert_eq!(series.name.text(), "metrics");

			assert_eq!(columns.len(), 2);

			assert_eq!(columns[0].name.text(), "ts");
			match &columns[0].ty {
				AstType::Named(ident) => {
					assert_eq!(ident.text(), "datetime")
				}
				_ => panic!("Expected simple type"),
			}

			assert_eq!(columns[1].name.text(), "value");
			match &columns[1].ty {
				AstType::Named(ident) => {
					assert_eq!(ident.text(), "Int16")
				}
				_ => panic!("Expected simple type"),
			}
			assert!(columns[1].properties.is_empty());

			assert!(key.is_some());
			assert_eq!(key.as_ref().unwrap().text(), "ts");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_table() {
	let source = r#"
        create table test::users{id: int16, name: utf8, is_premium: bool}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Table(AstCreateTable {
			table,
			columns,
			..
		}) => {
			assert_eq!(table.namespace[0].text(), "test");
			assert_eq!(table.name.text(), "users");
			assert_eq!(columns.len(), 3);

			{
				let col = &columns[0];
				assert_eq!(col.name.text(), "id");
				match &col.ty {
					AstType::Named(ident) => {
						assert_eq!(ident.text(), "int16")
					}
					_ => panic!("Expected simple type"),
				}
				assert!(col.properties.is_empty());
			}

			{
				let col = &columns[1];
				assert_eq!(col.name.text(), "name");
				match &col.ty {
					AstType::Named(ident) => {
						assert_eq!(ident.text(), "utf8")
					}
					_ => panic!("Expected simple type"),
				}
				assert!(col.properties.is_empty());
			}

			{
				let col = &columns[2];
				assert_eq!(col.name.text(), "is_premium");
				match &col.ty {
					AstType::Named(ident) => {
						assert_eq!(ident.text(), "bool")
					}
					_ => panic!("Expected simple type"),
				}
				assert!(col.properties.is_empty());
			}
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_table_with_auto_increment() {
	let source = r#"
        create table test::users { id: int32 with { auto_increment }, name: utf8 }
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Table(AstCreateTable {
			table,
			columns,
			..
		}) => {
			assert_eq!(table.namespace[0].text(), "test");
			assert_eq!(table.name.text(), "users");
			assert_eq!(columns.len(), 2);

			{
				let col = &columns[0];
				assert_eq!(col.name.text(), "id");
				match &col.ty {
					AstType::Named(ident) => {
						assert_eq!(ident.text(), "int32")
					}
					_ => panic!("Expected simple type"),
				}
				assert_eq!(col.properties.len(), 1);
				assert!(matches!(col.properties[0], AstColumnProperty::AutoIncrement));
			}

			{
				let col = &columns[1];
				assert_eq!(col.name.text(), "name");
				match &col.ty {
					AstType::Named(ident) => {
						assert_eq!(ident.text(), "utf8")
					}
					_ => panic!("Expected simple type"),
				}
				assert!(col.properties.is_empty());
			}
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_deferred_view() {
	let source = r#"
        create deferred view test::views{field: int16}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;
	match create {
		AstCreate::DeferredView(AstCreateDeferredView {
			view,
			columns,
			..
		}) => {
			assert_eq!(view.namespace[0].text(), "test");
			assert_eq!(view.name.text(), "views");

			assert_eq!(columns.len(), 1);

			let col = &columns[0];
			assert_eq!(col.name.text(), "field");
			match &col.ty {
				AstType::Named(ident) => {
					assert_eq!(ident.text(), "int16")
				}
				_ => panic!("Expected simple type"),
			}
			assert!(col.properties.is_empty());
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_bare_create_view_defaults_to_deferred() {
	let source = r#"
        create view test::views{field: int16}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;
	match create {
		AstCreate::DeferredView(AstCreateDeferredView {
			view,
			..
		}) => {
			assert_eq!(view.namespace[0].text(), "test");
			assert_eq!(view.name.text(), "views");
		}
		other => panic!("bare create view must parse as a deferred view, got {other:?}"),
	}
}

#[test]
fn test_create_transactional_view() {
	let source = r#"
        create transactional view test::myview{id: int32, name: utf8}
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;
	match create {
		AstCreate::TransactionalView(AstCreateTransactionalView {
			view,
			columns,
			..
		}) => {
			assert_eq!(view.namespace[0].text(), "test");
			assert_eq!(view.name.text(), "myview");

			assert_eq!(columns.len(), 2);

			{
				let col = &columns[0];
				assert_eq!(col.name.text(), "id");
				match &col.ty {
					AstType::Named(ident) => {
						assert_eq!(ident.text(), "int32")
					}
					_ => panic!("Expected simple type"),
				}
				assert!(col.properties.is_empty());
			}

			{
				let col = &columns[1];
				assert_eq!(col.name.text(), "name");
				match &col.ty {
					AstType::Named(ident) => {
						assert_eq!(ident.text(), "utf8")
					}
					_ => panic!("Expected simple type"),
				}
				assert!(col.properties.is_empty());
			}
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_ringbuffer() {
	let source = r#"
        create ringbuffer test::events { id: int32, data: utf8 } with { capacity: 10 }
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::RingBuffer(AstCreateRingBuffer {
			ringbuffer,
			columns,
			capacity,
			..
		}) => {
			assert_eq!(ringbuffer.namespace[0].text(), "test");
			assert_eq!(ringbuffer.name.text(), "events");
			assert_eq!(*capacity, 10);
			assert_eq!(columns.len(), 2);

			{
				let col = &columns[0];
				assert_eq!(col.name.text(), "id");
				match &col.ty {
					AstType::Named(ident) => {
						assert_eq!(ident.text(), "int32")
					}
					_ => panic!("Expected simple type"),
				}
			}

			{
				let col = &columns[1];
				assert_eq!(col.name.text(), "data");
				match &col.ty {
					AstType::Named(ident) => {
						assert_eq!(ident.text(), "utf8")
					}
					_ => panic!("Expected simple type"),
				}
			}
		}
		_ => unreachable!("Expected ring buffer create"),
	}
}

#[test]
fn test_create_transactional_view_with_query() {
	let source = r#"
        create transactional view test::myview{id: int32, name: utf8} as {
            from test::users
            where age > 18
        }
    "#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;
	match create {
		AstCreate::TransactionalView(AstCreateTransactionalView {
			view,
			columns,
			as_clause,
			..
		}) => {
			assert_eq!(view.namespace[0].text(), "test");
			assert_eq!(view.name.text(), "myview");
			assert_eq!(columns.len(), 2);
			assert!(as_clause.is_some());

			if let Some(as_statement) = as_clause {
				assert!(!as_statement.is_empty());
			}
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_create_dictionary_basic() {
	let source = "CREATE DICTIONARY token_mints FOR Utf8 AS Uint16";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Dictionary(dict) => {
			assert!(dict.dictionary.namespace.is_empty());
			assert_eq!(dict.dictionary.name.text(), "token_mints");
			match &dict.value_type {
				AstType::Named(ty) => assert_eq!(ty.text(), "Utf8"),
				_ => panic!("Expected named type"),
			}
			match &dict.id_type {
				AstType::Named(ty) => assert_eq!(ty.text(), "Uint16"),
				_ => panic!("Expected named type"),
			}
		}
		_ => unreachable!("Expected Dictionary create"),
	}
}

#[test]
fn test_create_dictionary_qualified() {
	let source = "CREATE DICTIONARY analytics::token_mints FOR Utf8 AS Uint32";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Dictionary(dict) => {
			assert_eq!(dict.dictionary.namespace[0].text(), "analytics");
			assert_eq!(dict.dictionary.name.text(), "token_mints");
			match &dict.value_type {
				AstType::Named(ty) => assert_eq!(ty.text(), "Utf8"),
				_ => panic!("Expected named type"),
			}
			match &dict.id_type {
				AstType::Named(ty) => assert_eq!(ty.text(), "Uint32"),
				_ => panic!("Expected named type"),
			}
		}
		_ => unreachable!("Expected Dictionary create"),
	}
}

#[test]
fn test_create_dictionary_blob_value() {
	let source = "CREATE DICTIONARY hashes FOR Blob AS Uint64";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Dictionary(dict) => {
			assert_eq!(dict.dictionary.name.text(), "hashes");
			match &dict.value_type {
				AstType::Named(ty) => assert_eq!(ty.text(), "Blob"),
				_ => panic!("Expected named type"),
			}
			match &dict.id_type {
				AstType::Named(ty) => assert_eq!(ty.text(), "Uint64"),
				_ => panic!("Expected named type"),
			}
		}
		_ => unreachable!("Expected Dictionary create"),
	}
}

#[test]
fn test_create_dictionary_if_not_exists() {
	let source = "CREATE DICTIONARY IF NOT EXISTS token_mints FOR Utf8 AS Uint32";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Dictionary(dict) => {
			assert!(dict.if_not_exists);
			assert!(dict.dictionary.namespace.is_empty());
			assert_eq!(dict.dictionary.name.text(), "token_mints");
			match &dict.value_type {
				AstType::Named(ty) => assert_eq!(ty.text(), "Utf8"),
				_ => panic!("Expected named type"),
			}
			match &dict.id_type {
				AstType::Named(ty) => assert_eq!(ty.text(), "Uint32"),
				_ => panic!("Expected named type"),
			}
		}
		_ => unreachable!("Expected Dictionary create"),
	}
}

#[test]
fn test_create_enum_basic() {
	let source = "CREATE ENUM Status { Active, Inactive, Pending }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Enum(AstCreateSumType {
			if_not_exists,
			name,
			variants,
			..
		}) => {
			assert!(!if_not_exists);
			assert!(name.namespace.is_empty());
			assert_eq!(name.name.text(), "Status");
			assert_eq!(variants.len(), 3);
			assert_eq!(variants[0].name.text(), "Active");
			assert_eq!(variants[1].name.text(), "Inactive");
			assert_eq!(variants[2].name.text(), "Pending");
			assert!(variants[0].columns.is_empty());
			assert!(variants[1].columns.is_empty());
			assert!(variants[2].columns.is_empty());
		}
		_ => unreachable!("Expected Enum create"),
	}
}

#[test]
fn test_create_enum_with_fields() {
	let source = "CREATE ENUM Object { Circle { radius: Float64 }, Rectangle { width: Float64, height: Float64 } }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Enum(AstCreateSumType {
			name,
			variants,
			..
		}) => {
			assert_eq!(name.name.text(), "Object");
			assert_eq!(variants.len(), 2);

			assert_eq!(variants[0].name.text(), "Circle");
			assert_eq!(variants[0].columns.len(), 1);
			assert_eq!(variants[0].columns[0].name.text(), "radius");

			assert_eq!(variants[1].name.text(), "Rectangle");
			assert_eq!(variants[1].columns.len(), 2);
			assert_eq!(variants[1].columns[0].name.text(), "width");
			assert_eq!(variants[1].columns[1].name.text(), "height");
		}
		_ => unreachable!("Expected Enum create"),
	}
}

#[test]
fn test_create_enum_qualified_name() {
	let source = "CREATE ENUM analytics::Status { Active, Inactive }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Enum(AstCreateSumType {
			name,
			variants,
			..
		}) => {
			assert_eq!(name.namespace[0].text(), "analytics");
			assert_eq!(name.name.text(), "Status");
			assert_eq!(variants.len(), 2);
		}
		_ => unreachable!("Expected Enum create"),
	}
}

#[test]
fn test_create_enum_if_not_exists() {
	let source = "CREATE ENUM IF NOT EXISTS Status { Active }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Enum(AstCreateSumType {
			if_not_exists,
			name,
			variants,
			..
		}) => {
			assert!(if_not_exists);
			assert!(name.namespace.is_empty());
			assert_eq!(name.name.text(), "Status");
			assert_eq!(variants.len(), 1);
			assert_eq!(variants[0].name.text(), "Active");
		}
		_ => unreachable!("Expected Enum create"),
	}
}

fn parse_queue_ast(source: &str) -> String {
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Create(create)) = result.nodes.first() else {
		panic!("not create")
	};
	let create = &**create;

	match create {
		AstCreate::Queue(AstCreateQueue {
			queue,
			columns,
			partition_by,
			dispatch,
			done,
			retry,
			..
		}) => {
			let AstQueueDispatch::Fifo(fifo) = dispatch;
			format!(
				"ns={:?} name={} columns={:?} partition_by={:?} ordered_by={:?} done={:?} retry={:?}",
				queue.namespace.iter().map(|n| n.text().to_string()).collect::<Vec<_>>(),
				queue.name.text(),
				columns.iter().map(|c| c.name.text().to_string()).collect::<Vec<_>>(),
				partition_by.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(),
				fifo.ordered_by.as_ref().map(|t| t.text().to_string()),
				done.as_ref().map(|r| r.ttl.as_ref().map(|t| t.fragment.text().to_string())),
				retry.as_ref().map(|r| (
					r.attempts.as_ref().map(|t| t.text().to_string()),
					r.backoff.as_ref().map(|t| t.fragment.text().to_string())
				)),
			)
		}
		_ => unreachable!("expected a CREATE QUEUE ast"),
	}
}

fn parse_queue_must_fail(source: &str) -> String {
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let err = parser.parse().expect_err("expected CREATE QUEUE to fail parsing");
	format!("{:?}", err)
}

#[test]
fn test_create_queue_with_all_options() {
	let rendered = parse_queue_ast(
		r#"CREATE QUEUE ns::jobs { order_id: uuid7, kind: utf8 } WITH {
			partition: { by: { kind } },
			fifo: { ordered_by: order_id },
			retention: { done: 7d },
			retry: { attempts: 5, backoff: 10s }
		}"#,
	);

	assert_eq!(
		rendered,
		r#"ns=["ns"] name=jobs columns=["order_id", "kind"] partition_by=["kind"] ordered_by=Some("order_id") done=Some(Some("7d")) retry=Some((Some("5"), Some("10s")))"#
	);
}

#[test]
fn test_create_queue_with_only_the_dispatch_block() {
	let rendered = parse_queue_ast("CREATE QUEUE ns::jobs { order_id: uuid7 } WITH { fifo: {} }");

	assert_eq!(
		rendered,
		r#"ns=["ns"] name=jobs columns=["order_id"] partition_by=[] ordered_by=None done=None retry=None"#
	);
}

#[test]
fn test_create_queue_without_a_dispatch_block_is_rejected() {
	let bare = parse_queue_must_fail("CREATE QUEUE ns::jobs { id: int32 }");
	assert!(bare.contains("dispatch block"), "got: {}", bare);

	let other_options =
		parse_queue_must_fail(r#"CREATE QUEUE ns::jobs { id: int32 } WITH { retention: { done: 7d } }"#);
	assert!(other_options.contains("dispatch block"), "got: {}", other_options);
}

#[test]
fn test_create_queue_with_two_dispatch_blocks_is_rejected() {
	let err = parse_queue_must_fail("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {}, fifo: {} }");
	assert!(err.contains("exactly one dispatch block"), "got: {}", err);
}

#[test]
fn test_create_queue_rejects_dispatch_options_at_the_top_level() {
	let err = parse_queue_must_fail("CREATE QUEUE ns::jobs { id: int32 } WITH { ordered_by: id }");
	assert!(err.contains("ordered_by"), "got: {}", err);
}

#[test]
fn test_create_queue_with_partition_by_only() {
	let rendered = parse_queue_ast(
		"CREATE QUEUE ns::jobs { id: int32, region: utf8 } WITH { partition: { by: { region, id } }, fifo: {} }",
	);

	assert!(rendered.contains(r#"partition_by=["region", "id"]"#), "got: {}", rendered);
	assert!(rendered.contains("ordered_by=None done=None retry=None"), "got: {}", rendered);
}

#[test]
fn test_create_queue_partitions_key_in_fifo_is_rejected() {
	let msg = parse_queue_must_fail("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: { partitions: 8 } }");

	assert!(msg.contains("ordered_by"), "error should name the valid fifo key, got: {}", msg);
	assert!(!msg.contains("'partitions'"), "the removed key must not be offered, got: {}", msg);
}

#[test]
fn test_create_queue_partition_clause_must_name_by() {
	let msg = parse_queue_must_fail("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {}, partition: 4 }");

	assert!(!msg.is_empty(), "expected a parse error message");
}

#[test]
fn test_create_queue_with_ordered_by_only() {
	let rendered = parse_queue_ast("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: { ordered_by: id } }");

	assert!(rendered.contains(r#"ordered_by=Some("id")"#), "got: {}", rendered);
	assert!(rendered.contains("partition_by=[]"), "got: {}", rendered);
}

#[test]
fn test_create_queue_with_done_ttl_only() {
	let rendered =
		parse_queue_ast(r#"CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {}, retention: { done: 1h } }"#);

	assert!(rendered.contains(r#"done=Some(Some("1h"))"#), "got: {}", rendered);
	assert!(rendered.contains("retry=None"), "got: {}", rendered);
}

#[test]
fn test_create_queue_with_partial_retry() {
	let rendered = parse_queue_ast("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {}, retry: { attempts: 2 } }");

	assert!(rendered.contains(r#"retry=Some((Some("2"), None))"#), "got: {}", rendered);
}

#[test]
fn test_create_queue_unknown_option_rejected() {
	let msg = parse_queue_must_fail("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {}, retain: 4 }");

	assert!(msg.contains("'fifo'"), "error should name the valid options, got: {}", msg);
}

#[test]
fn test_create_queue_unknown_done_key_rejected() {
	let msg = parse_queue_must_fail(
		r#"CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {}, retention: { dead: 7d } }"#,
	);

	assert!(msg.contains("done"), "error should name the valid done key, got: {}", msg);
}

#[test]
fn test_create_queue_unknown_retry_key_rejected() {
	let msg = parse_queue_must_fail("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {}, retry: { tries: 3 } }");

	assert!(msg.contains("attempts"), "error should name the valid retry keys, got: {}", msg);
}

#[test]
fn test_create_queue_non_text_backoff_rejected() {
	let msg =
		parse_queue_must_fail("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {}, retry: { backoff: 10 } }");

	assert!(!msg.is_empty(), "expected a parse error message");
}

fn parse_series(source: &Arc<str>) -> Result<AstCreateSeries, ValueError> {
	let tokens = tokenize(Arc::clone(source))?;
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse()?;
	let statement = result.pop().unwrap();
	let Some(Ast::Create(create)) = statement.nodes.into_iter().next() else {
		panic!("expected CREATE SERIES");
	};
	match *create {
		AstCreate::Series(series) => Ok(series),
		_ => panic!("expected CREATE SERIES"),
	}
}

fn series_error(source: &str) -> String {
	let shared_source: Arc<str> = Arc::from(source);
	let err = parse_series(&shared_source).expect_err("the DDL must be rejected");
	format!("{:?}", err.diagnostic())
}

#[test]
fn test_create_series_with_encoding_keeps_name_and_param_order() {
	let shared_source: Arc<str> = Arc::from(
		"create series ns::s { ts: int64, open: int64, high: int64, low: int64, close: int64 } with { key: ts, column: { encoding: { ohlcv: { open: o, high: h, low: l, close: c } } } }",
	);
	let series = parse_series(&shared_source).unwrap();
	let encoding = series.column.unwrap().encoding.unwrap();
	assert_eq!(encoding.name.text(), "ohlcv");
	let params: Vec<(&str, &str)> = encoding.params.iter().map(|(k, v)| (k.text(), v.text())).collect();
	assert_eq!(params, vec![("open", "o"), ("high", "h"), ("low", "l"), ("close", "c")]);
	assert_eq!(series.key.unwrap().text(), "ts");
}

#[test]
fn test_create_series_encoding_with_two_names_fails() {
	let message = series_error(
		"create series ns::s { ts: int64, v: int64 } with { key: ts, column: { encoding: { a: {}, b: {} } } }",
	);
	assert!(message.contains("exactly one encoding name"), "{message}");
}

#[test]
fn test_create_series_encoding_duplicate_param_fails() {
	let message = series_error(
		"create series ns::s { ts: int64, v: int64 } with { key: ts, column: { encoding: { d: { column: a, column: b } } } }",
	);
	assert!(message.contains("unique encoding parameter names"), "{message}");
}

#[test]
fn test_create_series_encoding_rejects_non_identifier_value() {
	series_error(
		"create series ns::s { ts: int64, v: int64 } with { key: ts, column: { encoding: { d: { column: 1 } } } }",
	);
}

#[test]
fn test_create_series_without_encoding_has_none() {
	let shared_source: Arc<str> = Arc::from("create series ns::s { ts: int64, v: int64 } with { key: ts }");
	let series = parse_series(&shared_source).unwrap();
	assert!(series.column.is_none());
}

#[test]
fn test_create_series_with_empty_column_block_has_no_encoding() {
	let shared_source: Arc<str> =
		Arc::from("create series ns::s { ts: int64, v: int64 } with { key: ts, column: {} }");
	let series = parse_series(&shared_source).unwrap();
	assert!(series.column.unwrap().encoding.is_none());
}

#[test]
fn test_create_series_with_empty_encoding_fails() {
	let message =
		series_error("create series ns::s { ts: int64, v: int64 } with { key: ts, column: { encoding: {} } }");
	assert!(message.contains("exactly one encoding name"), "{message}");
}

#[test]
fn test_create_series_column_given_twice_fails() {
	let message = series_error(
		"create series ns::s { ts: int64, v: int64 } with { key: ts, column: {}, column: { encoding: { d: { column: v } } } }",
	);
	assert!(message.contains("'column' given once"), "{message}");
}

#[test]
fn test_create_series_encoding_given_twice_in_column_fails() {
	let message = series_error(
		"create series ns::s { ts: int64, v: int64 } with { key: ts, column: { encoding: { a: {} }, encoding: { b: {} } } }",
	);
	assert!(message.contains("'encoding' given once"), "{message}");
}

#[test]
fn test_create_series_column_block_rejects_unknown_key() {
	let message =
		series_error("create series ns::s { ts: int64, v: int64 } with { key: ts, column: { stats: x } }");
	assert!(message.contains("'encoding'"), "{message}");
}

#[test]
fn test_create_series_non_identifier_with_key_names_all_seven_keys() {
	let message = series_error("create series ns::s { ts: int64, v: int64 } with { 1: x }");
	assert!(
		message.contains(
			"'key', 'tag', 'precision', 'partition', 'row', 'durability', 'time', 'eviction', or 'column'"
		),
		"{message}"
	);
}

#[test]
fn test_create_table_rejects_column_block() {
	let source = "create table ns::t { id: int32 } with { column: { encoding: { d: { column: id } } } }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	assert!(parser.parse().is_err());
}

use crate::ast::ast::create_object::AstTimeDeclaration;

fn declared_in(source: &str) -> Result<String, ValueError> {
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = parser.parse()?;
	let statement = result.pop().unwrap();
	let Some(Ast::Create(create)) = statement.nodes.first() else {
		panic!("expected a CREATE statement");
	};
	let decl = match &**create {
		AstCreate::Table(t) => &t.time_declaration,
		AstCreate::Series(s) => &s.time_declaration,
		AstCreate::RingBuffer(r) => &r.time_declaration,
		AstCreate::Queue(q) => &q.time_declaration,
		other => panic!("statement carries no time declaration: {other:?}"),
	};
	Ok(match decl {
		AstTimeDeclaration::Undeclared => "undeclared".to_string(),
		AstTimeDeclaration::Processing(_) => "processing".to_string(),
		AstTimeDeclaration::Event {
			column,
			..
		} => format!("event({})", column.text()),
	})
}

fn declared(source: &str) -> String {
	declared_in(source).expect("statement must parse")
}

fn rejected(source: &str) {
	assert!(declared_in(source).is_err(), "must be rejected: {source}");
}

#[test]
fn the_event_keyword_carries_its_column_inside_the_parens() {
	assert_eq!(
		declared(r#"create table ns::trades { a: int32 } with { time: event(block_time) }"#),
		"event(block_time)"
	);
}

#[test]
fn the_processing_value_parses_through_the_same_key() {
	assert_eq!(declared(r#"create table ns::audit { a: int32 } with { time: processing }"#), "processing");
}

#[test]
fn the_none_value_is_rejected() {
	// Every object carries #time, so a time: none declaration must fail at parse rather than read as undeclared.
	rejected(r#"create table ns::token { a: int32 } with { time: none }"#);
}

#[test]
fn a_populator_column_may_be_named_with_a_keyword() {
	assert_eq!(declared(r#"create table ns::t { a: int32 } with { time: event(event) }"#), "event(event)");
}

#[test]
fn event_without_a_column_does_not_parse() {
	rejected(r#"create table ns::t { a: int32 } with { time: event }"#);
	rejected(r#"create table ns::t { a: int32 } with { time: event() }"#);
}

#[test]
fn a_column_may_not_be_attached_to_processing() {
	rejected(r#"create table ns::t { a: int32 } with { time: processing(at) }"#);
}

#[test]
fn the_removed_ts_key_is_no_longer_accepted() {
	rejected(r#"create table ns::t { a: int32 } with { ts: block_time }"#);
	rejected(r#"create table ns::t { a: int32 } with { time: event(at), ts: at }"#);
}

#[test]
fn an_unknown_time_value_is_rejected() {
	rejected(r#"create table ns::t { a: int32 } with { time: wallclock }"#);
}

#[test]
fn a_source_object_may_omit_the_declaration_entirely() {
	assert_eq!(declared(r#"create table ns::t { a: int32 }"#), "undeclared");
	assert_eq!(
		declared(r#"create table ns::t { a: int32 } with { partition: { by: { a } } }"#),
		"undeclared",
		"a WITH block that declares only other keys still leaves the time declaration empty"
	);
}

#[test]
fn every_source_object_accepts_the_declaration() {
	assert_eq!(declared(r#"create table ns::t { a: int32 } with { time: event(at) }"#), "event(at)", "table");
	assert_eq!(
		declared(r#"create series ns::s { a: int32 } with { key: a, time: event(at) }"#),
		"event(at)",
		"series"
	);
	assert_eq!(
		declared(r#"create ringbuffer ns::r { a: int32 } with { capacity: 10, time: event(at) }"#),
		"event(at)",
		"ringbuffer"
	);
	assert_eq!(
		declared(r#"create queue ns::q { a: int32 } with { fifo: {}, time: event(at) }"#),
		"event(at)",
		"queue"
	);
}

#[test]
fn a_view_rejects_a_time_declaration_outright() {
	for source in [
		r#"create deferred view ns::v { a: int32 } with { time: event(at) } as { from ns::t }"#,
		r#"create deferred view ns::v { a: int32 } with { time: none } as { from ns::t }"#,
		r#"create transactional view ns::v { a: int32 } with { time: processing } as { from ns::t }"#,
	] {
		rejected(source);
	}
}

#[test]
fn a_storage_backed_view_rejects_a_time_declaration_too() {
	for source in [
		r#"create deferred ringbuffer view ns::v { a: int32 } with { capacity: 10, time: event(at) } as { from ns::t }"#,
		r#"create transactional ringbuffer view ns::v { a: int32 } with { capacity: 10, time: none } as { from ns::t }"#,
		r#"create deferred series view ns::v { a: int32 } with { key: a, time: event(at) } as { from ns::t }"#,
		r#"create transactional series view ns::v { a: int32 } with { key: a, time: processing } as { from ns::t }"#,
	] {
		rejected(source);
	}
}

#[test]
fn an_unknown_with_key_is_still_rejected_and_lists_the_time_key() {
	let err = declared_in(r#"create table ns::t { a: int32 } with { bogus: 1 }"#).unwrap_err();
	let message = format!("{:?}", err.diagnostic());

	assert!(message.contains("time"), "the diagnostic must offer `time`: {message}");
	assert!(!message.contains("'ts'"), "the diagnostic must not still offer the removed `ts`: {message}");
}

fn create_error(source: &str) -> String {
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let err = parser.parse().expect_err("the DDL must be rejected");
	format!("{:?}", err.diagnostic())
}

fn both_ringbuffer_forms(eviction: &str) -> [String; 2] {
	[
		format!("create ringbuffer ns::r {{ a: int32 }} with {{ capacity: 1, {eviction} }}"),
		format!(
			"create deferred ringbuffer view ns::v {{ a: int32 }} with {{ capacity: 1, {eviction} }} as {{ from ns::t }}"
		),
	]
}

#[test]
fn eviction_rejects_a_repeated_eviction_key() {
	for source in both_ringbuffer_forms("row: { ttl: 1h }, eviction: { ttl: silent }, eviction: { ttl: visible }") {
		let message = create_error(&source);
		assert!(message.contains("`eviction` must be unique"), "{message}");
	}
}

#[test]
fn eviction_rejects_a_repeated_reason() {
	for source in both_ringbuffer_forms("row: { ttl: 1h }, eviction: { ttl: silent, ttl: visible }") {
		let message = create_error(&source);
		assert!(message.contains("eviction reason `ttl` must be unique"), "{message}");
	}
}

#[test]
fn eviction_rejects_an_unknown_reason() {
	for source in both_ringbuffer_forms("eviction: { overflow: silent }") {
		let message = create_error(&source);
		assert!(message.contains("expected 'ttl', found `overflow`"), "{message}");
	}
}

#[test]
fn eviction_accepts_ttl_on_both_ringbuffer_forms() {
	for source in both_ringbuffer_forms("row: { ttl: 1h }, eviction: { ttl: visible }") {
		parse_ok(&source);
	}
}

#[test]
fn eviction_rejects_consume_as_an_unknown_reason() {
	for source in both_ringbuffer_forms("eviction: { consume: silent }") {
		let message = create_error(&source);
		assert!(message.contains("expected 'ttl', found `consume`"), "{message}");
	}
}

#[test]
fn eviction_rejects_capacity_on_both_ringbuffer_forms() {
	for source in both_ringbuffer_forms("eviction: { capacity: silent }") {
		let message = create_error(&source);
		assert!(message.contains("expected 'ttl', found `capacity`"), "{source}: {message}");
	}
}

fn parse_ok(source: &str) {
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	if let Err(err) = parser.parse() {
		panic!("the DDL must be accepted: {source}: {:?}", err.diagnostic());
	}
}

fn every_ttl_form(row: &str, eviction: &str) -> [String; 8] {
	let sep = if row.is_empty() {
		""
	} else {
		", "
	};
	[
		format!("create table ns::t {{ a: int32 }} with {{ {row}{sep}{eviction} }}"),
		format!("create series ns::s {{ ts: datetime, a: int32 }} with {{ key: ts, {row}{sep}{eviction} }}"),
		format!("create ringbuffer ns::r {{ a: int32 }} with {{ capacity: 1, {row}{sep}{eviction} }}"),
		format!(
			"create deferred view ns::v {{ a: int32 }} with {{ {row}{sep}{eviction} }} as {{ from ns::t }}"
		),
		format!(
			"create transactional view ns::v {{ a: int32 }} with {{ {row}{sep}{eviction} }} as {{ from ns::t }}"
		),
		format!(
			"create deferred ringbuffer view ns::v {{ a: int32 }} with {{ capacity: 1, {row}{sep}{eviction} }} as {{ from ns::t }}"
		),
		format!(
			"create deferred series view ns::v {{ ts: datetime, a: int32 }} with {{ key: ts, {row}{sep}{eviction} }} as {{ from ns::t }}"
		),
		format!(
			"create deferred view ns::v {{ a: int32 }} with {{ {eviction}{sep}{row} }} as {{ from ns::t }}"
		),
	]
}

fn table_like_forms(eviction: &str) -> [String; 4] {
	[
		format!("create table ns::t {{ a: int32 }} with {{ row: {{ ttl: 1h }}, {eviction} }}"),
		format!(
			"create series ns::s {{ ts: datetime, a: int32 }} with {{ key: ts, row: {{ ttl: 1h }}, {eviction} }}"
		),
		format!(
			"create deferred view ns::v {{ a: int32 }} with {{ row: {{ ttl: 1h }}, {eviction} }} as {{ from ns::t }}"
		),
		format!(
			"create deferred series view ns::v {{ ts: datetime, a: int32 }} with {{ key: ts, row: {{ ttl: 1h }}, {eviction} }} as {{ from ns::t }}"
		),
	]
}

#[test]
fn eviction_ttl_is_accepted_wherever_a_row_ttl_is_declared() {
	for value in ["visible", "silent"] {
		for source in every_ttl_form("row: { ttl: 1h }", &format!("eviction: {{ ttl: {value} }}")) {
			parse_ok(&source);
		}
	}
}

#[test]
fn eviction_ttl_without_a_row_ttl_is_rejected() {
	for source in every_ttl_form("", "eviction: { ttl: visible }") {
		let message = create_error(&source);
		assert!(message.contains("eviction reason `ttl` requires `row: { ttl: .. }`"), "{source}: {message}");
	}
}

#[test]
fn eviction_ttl_rejects_a_repeated_reason() {
	for source in every_ttl_form("row: { ttl: 1h }", "eviction: { ttl: visible, ttl: silent }") {
		let message = create_error(&source);
		assert!(message.contains("eviction reason `ttl` must be unique"), "{source}: {message}");
	}
}

#[test]
fn eviction_rejects_a_repeated_eviction_key_on_table_like_forms() {
	for source in table_like_forms("eviction: { ttl: visible }, eviction: { ttl: silent }") {
		let message = create_error(&source);
		assert!(message.contains("`eviction` must be unique"), "{source}: {message}");
	}
}

#[test]
fn eviction_on_table_like_forms_offers_only_ttl() {
	for source in table_like_forms("eviction: { capacity: silent }") {
		let message = create_error(&source);
		assert!(message.contains("expected 'ttl', found `capacity`"), "{source}: {message}");
	}
}

#[test]
fn eviction_consume_is_an_unknown_reason_on_every_form() {
	for source in every_ttl_form("row: { ttl: 1h }", "eviction: { consume: silent }") {
		let reasons = "'ttl'";
		let message = create_error(&source);
		assert!(message.contains(&format!("expected {reasons}, found `consume`")), "{source}: {message}");
	}
}

#[test]
fn eviction_on_a_queue_is_rejected() {
	let message = create_error("create queue ns::q { a: int32 } with { fifo: {}, eviction: { ttl: visible } }");
	assert!(message.contains("`eviction`"), "{message}");
}

#[test]
fn eviction_is_listed_by_every_unknown_key_error_that_accepts_it() {
	let cases = [
		(
			"create table ns::t { a: int32 } with { evict: x }",
			"'row', 'durability', 'partition', 'time', or 'eviction'",
		),
		(
			"create ringbuffer ns::r { a: int32 } with { capacity: 1, evict: x }",
			"'capacity', 'durability', 'eviction', 'partition', 'row', or 'time'",
		),
		(
			"create ringbuffer ns::r { a: int32 } with { capacity: 1, 1: x }",
			"'capacity', 'durability', 'eviction', 'partition', or 'row'",
		),
		(
			"create deferred ringbuffer view ns::v { a: int32 } with { capacity: 1, evict: x } as { from ns::t }",
			"'capacity', 'eviction', 'partition', or 'row'",
		),
		(
			"create series ns::s { ts: datetime, a: int32 } with { key: ts, evict: x }",
			"'key', 'tag', 'precision', 'partition', 'row', 'durability', 'time', 'eviction', or 'column'",
		),
		(
			"create deferred series view ns::v { ts: datetime, a: int32 } with { key: ts, evict: x } as { from ns::t }",
			"'key', 'precision', 'partition', 'row', or 'eviction'",
		),
		(
			"create deferred view ns::v { a: int32 } with { evict: x } as { from ns::t }",
			"'eviction', 'partition', or 'row'",
		),
		(
			"create transactional view ns::v { a: int32 } with { evict: x } as { from ns::t }",
			"'eviction', 'partition', or 'row'",
		),
	];
	for (source, keys) in cases {
		let message = create_error(source);
		assert!(message.contains(keys), "{source}: {message}");
	}
}

use crate::ast::ast::create_view::{AstTimestampPrecision, AstViewStorageKind};

fn group(source: &str, check: impl FnOnce(&AstViewStorageKind, &[Option<String>])) {
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = match parser.parse() {
		Ok(result) => result,
		Err(err) => panic!("the DDL must be accepted: {source}: {:?}", err.diagnostic()),
	};
	let statement = result.pop().unwrap();
	let Some(Ast::Create(create)) = statement.nodes.into_iter().next() else {
		panic!("expected CREATE");
	};
	let AstCreate::DeferredWindowedViewGroup(group) = &*create else {
		panic!("expected a windowed view group");
	};
	let evictions = group
		.members
		.iter()
		.map(|m| {
			m.settings
				.as_ref()
				.and_then(|s| s.ttl_eviction.as_ref())
				.map(|eviction| eviction.word.text().to_string())
		})
		.collect::<Vec<_>>();
	check(&group.storage_kind, &evictions);
}

#[test]
fn a_plain_group_is_a_table_and_keeps_its_partition() {
	let source = format!(
		"create deferred windowed view group ns::g {{ a: int32 }} with {{ partition: {{ by: {{ a }} }}, members: [ {{ view: ns::g1, duration: 1s }} ] }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
	);
	group(&source, |kind, _| match kind {
		AstViewStorageKind::Table {
			partition_by,
		} => assert_eq!(partition_by, &vec![bare("a")]),
		other => panic!("expected a table group, got {other:?}"),
	});
}

#[test]
fn a_ringbuffer_group_carries_capacity_and_partition() {
	let source = format!(
		"create deferred windowed ringbuffer view group ns::g {{ a: int32 }} with {{ members: [ {{ view: ns::g1, duration: 1s }} ], capacity: 5, partition: {{ by: {{ a }} }} }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
	);
	group(&source, |kind, _| match kind {
		AstViewStorageKind::RingBuffer {
			capacity,
			partition_by,
		} => {
			assert_eq!(*capacity, 5);
			assert_eq!(partition_by, &vec![bare("a")]);
		}
		other => panic!("expected a ringbuffer group, got {other:?}"),
	});
}

#[test]
fn a_ringbuffer_group_refuses_capacity_eviction() {
	let message = create_error(&format!(
		"create deferred windowed ringbuffer view group ns::g {{ a: int32 }} with {{ members: [ {{ view: ns::g1, duration: 1s }} ], capacity: 5, eviction: {{ capacity: silent }} }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
	));
	assert!(message.contains("'ttl'"), "{message}");
}

#[test]
fn a_series_group_carries_key_and_precision() {
	let source = format!(
		"create deferred windowed series view group ns::g {{ a: int32, ts: datetime }} with {{ key: ts, precision: microsecond, members: [ {{ view: ns::g1, duration: 1s }} ] }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
	);
	group(&source, |kind, _| match kind {
		AstViewStorageKind::Series {
			key_column,
			precision,
			partition_by,
		} => {
			assert_eq!(key_column, "ts");
			assert!(matches!(precision, Some(AstTimestampPrecision::Microsecond)));
			assert!(partition_by.is_empty());
		}
		other => panic!("expected a series group, got {other:?}"),
	});
}

#[test]
fn a_ttl_eviction_reaches_only_members_with_a_ttl() {
	let source = format!(
		"create deferred windowed view group ns::g {{ a: int32 }} with {{ eviction: {{ ttl: visible }}, members: [ {{ view: ns::g1, duration: 1s, row: {{ ttl: 1m }} }}, {{ view: ns::g3, duration: 3s }} ] }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
	);
	group(&source, |_, evictions| {
		assert_eq!(evictions, &[Some("visible".to_string()), None]);
	});
}

#[test]
fn a_ttl_eviction_with_no_member_ttl_is_rejected() {
	let message = create_error(&format!(
		"create deferred windowed view group ns::g {{ a: int32 }} with {{ eviction: {{ ttl: silent }}, members: [ {{ view: ns::g1, duration: 1s }} ] }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
	));
	assert!(message.contains("row: { ttl: .. }"), "{message}");
}

#[test]
fn a_ringbuffer_group_without_capacity_is_rejected() {
	let message = create_error(&format!(
		"create deferred windowed ringbuffer view group ns::g {{ a: int32 }} with {{ members: [ {{ view: ns::g1, duration: 1s }} ] }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
	));
	assert!(message.contains("'capacity'"), "{message}");
}

#[test]
fn storage_keys_of_another_kind_are_rejected() {
	for (source, listed) in [
		(
			format!(
				"create deferred windowed view group ns::g {{ a: int32 }} with {{ capacity: 5, members: [ {{ view: ns::g1, duration: 1s }} ] }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
			),
			"'members', 'partition', or 'eviction'",
		),
		(
			format!(
				"create deferred windowed ringbuffer view group ns::g {{ a: int32 }} with {{ capacity: 5, key: a, members: [ {{ view: ns::g1, duration: 1s }} ] }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
			),
			"'members', 'capacity', 'partition', or 'eviction'",
		),
		(
			format!(
				"create deferred windowed series view group ns::g {{ a: int32 }} with {{ row: {{ ttl: 1m }}, members: [ {{ view: ns::g1, duration: 1s }} ] }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
			),
			"'members', 'key', 'precision', 'partition', or 'eviction'",
		),
	] {
		let message = create_error(&source);
		assert!(message.contains(listed), "{source}: {message}");
	}
}

#[test]
fn a_group_without_members_key_is_rejected() {
	let message = create_error(&format!(
		"create deferred windowed ringbuffer view group ns::g {{ a: int32 }} with {{ capacity: 5 }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
	));
	assert!(message.contains("'members'"), "{message}");
}

fn parse_queue_view(with: &str) -> Result<(), ValueError> {
	let source = format!("create deferred queue view ns::v {{ id: int32 }} with {{ {with} }} {QUEUE_VIEW_AS}");
	let shared_source: Arc<str> = Arc::from(&*source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	parser.parse().map(|_| ())
}

#[test]
fn a_queue_view_carries_every_plain_queue_option_to_the_plan() {
	let source = format!(
		"create deferred queue view ns::v {{ id: int32 }} with {{ partition: {{ by: {{ id }} }}, fifo: {{ ordered_by: id }}, retention: {{ done: 1h }}, retry: {{ attempts: 3, backoff: 1s }} }} {QUEUE_VIEW_AS}"
	);
	let shared_source: Arc<str> = Arc::from(&*source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut statements = parser.parse().unwrap();
	let Ast::Create(create) = statements[0].nodes.remove(0) else {
		panic!("expected a create statement");
	};
	let AstCreate::DeferredView(view) = *create else {
		panic!("expected a deferred view");
	};
	let AstViewStorageKind::Queue {
		partition_by,
		..
	} = &view.storage_kind
	else {
		panic!("expected queue storage, got {:?}", view.storage_kind);
	};
	assert_eq!(partition_by, &vec![bare("id")]);
	let options = view.queue.expect("the options must reach the logical plan");
	assert!(options.done.is_some());
	assert!(options.retry.is_some());
	let AstQueueDispatch::Fifo(fifo) = options.dispatch;
	assert_eq!(fifo.ordered_by.map(|t| t.text().to_string()), Some("id".to_string()));
}

#[test]
fn a_queue_view_refuses_what_only_other_storage_supports() {
	for (key, with) in [
		("deduplicate", "fifo: {}, deduplicate: { by: { id } }"),
		("time", "fifo: {}, time: processing"),
		("row", "fifo: {}, row: { ttl: 1s }"),
		("eviction", "fifo: {}, eviction: { ttl: silent }"),
	] {
		let message = parse_queue_view(with).expect_err(with).to_string();
		assert!(message.contains(&format!("does not support `{key}`")), "{key}: {message}");
	}
	let message = parse_queue_view("fifo: {}, capacity: 5").expect_err("capacity").to_string();
	assert!(message.contains("'retention'"), "an unknown key must name the valid ones: {message}");
}

#[test]
fn a_queue_view_needs_exactly_one_dispatch_block() {
	let missing = parse_queue_view("retry: { attempts: 3 }").expect_err("no dispatch").to_string();
	assert!(missing.contains("CREATE DEFERRED QUEUE VIEW requires a dispatch block"), "{missing}");
	assert!(parse_queue_view("fifo: {}, fifo: {}").is_err());
	assert!(parse_queue_view("fifo: {}").is_ok());
}

#[test]
fn a_transactional_queue_view_is_refused_rather_than_panicking() {
	let source =
		format!("create transactional queue view ns::v {{ id: int32 }} with {{ fifo: {{}} }} {QUEUE_VIEW_AS}");
	let shared_source: Arc<str> = Arc::from(&*source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let message = parser.parse().map(|_| ()).expect_err("transactional must fail").to_string();
	assert!(message.contains("deferred only"), "{message}");
}

use crate::ast::ast::create_view::AstCreateDurableSubscription;

fn with_durable_subscription<R>(tail: &str, check: impl FnOnce(AstCreateDurableSubscription) -> R) -> R {
	let source = format!("create durable subscription ns::feed {{ id: int32, kind: utf8 }} {tail}");
	let shared_source: Arc<str> = Arc::from(&*source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut statements = parser.parse().unwrap();
	let Ast::Create(create) = statements[0].nodes.remove(0) else {
		panic!("expected a create statement");
	};
	let AstCreate::DurableSubscription(subscription) = *create else {
		panic!("expected a durable subscription");
	};
	check(subscription)
}

fn durable_subscription_error(tail: &str) -> String {
	let source = format!("create durable subscription ns::feed {{ id: int32, kind: utf8 }} {tail}");
	let shared_source: Arc<str> = Arc::from(&*source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	parser.parse().map(|_| ()).expect_err(tail).to_string()
}

#[test]
fn a_durable_subscription_parses_without_a_with_block() {
	with_durable_subscription(QUEUE_VIEW_AS, |subscription| {
		assert_eq!(subscription.subscription.namespace[0].text(), "ns");
		assert_eq!(subscription.subscription.name.text(), "feed");
		assert_eq!(subscription.columns.len(), 2);
		assert_eq!(subscription.as_clause.nodes.len(), 1);
		assert!(subscription.queue.partition_by.is_empty());
		assert!(subscription.queue.dispatch.is_none());
		assert!(subscription.queue.done.is_none());
		assert!(subscription.queue.retry.is_none());
	});
}

#[test]
fn a_durable_subscription_takes_an_empty_with_block_and_an_empty_queue_block() {
	for with in ["with {}", "with { queue: {} }"] {
		with_durable_subscription(&format!("{with} {QUEUE_VIEW_AS}"), |subscription| {
			assert!(subscription.queue.dispatch.is_none(), "{with}");
			assert!(subscription.queue.partition_by.is_empty(), "{with}");
		});
	}
}

#[test]
fn a_durable_subscription_carries_every_queue_option() {
	let with = "with { queue: { partition: { by: { kind } }, fifo: { ordered_by: id }, retention: { done: 1h }, retry: { attempts: 3, backoff: 1s } } }";
	with_durable_subscription(&format!("{with} {QUEUE_VIEW_AS}"), |subscription| {
		assert_eq!(subscription.queue.partition_by, vec![bare("kind")]);
		assert!(subscription.queue.done.is_some());
		assert!(subscription.queue.retry.is_some());
		let Some(AstQueueDispatch::Fifo(fifo)) = subscription.queue.dispatch else {
			panic!("the fifo block must reach the plan");
		};
		assert_eq!(fifo.ordered_by.map(|t| t.text().to_string()), Some("id".to_string()));
	});
}

#[test]
fn a_durable_subscription_keeps_an_empty_fifo_block_apart_from_no_fifo_block() {
	with_durable_subscription(&format!("with {{ queue: {{ fifo: {{}} }} }} {QUEUE_VIEW_AS}"), |subscription| {
		let Some(AstQueueDispatch::Fifo(fifo)) = subscription.queue.dispatch else {
			panic!("an explicit fifo block must not look like a missing one");
		};
		assert!(fifo.ordered_by.is_none());
	});
}

#[test]
fn a_queue_option_outside_the_queue_block_names_the_queue_key() {
	let message = durable_subscription_error(&format!("with {{ fifo: {{}} }} {QUEUE_VIEW_AS}"));
	assert!(message.contains("expected 'queue', found `fifo`"), "{message}");
}

#[test]
fn a_durable_subscription_refuses_deduplicate_and_time() {
	for (key, options) in [("deduplicate", "deduplicate: { by: { id } }"), ("time", "time: processing")] {
		let message = durable_subscription_error(&format!("with {{ queue: {{ {options} }} }} {QUEUE_VIEW_AS}"));
		assert!(message.contains(&format!("does not support `{key}`")), "{key}: {message}");
	}
}

#[test]
fn a_durable_subscription_needs_its_query() {
	let message = durable_subscription_error("with { queue: {} } ;");
	assert!(message.contains("'as'"), "{message}");
}

fn partition_of(source: &str) -> Vec<AstPartitionColumn> {
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = match parser.parse() {
		Ok(result) => result,
		Err(err) => panic!("the DDL must be accepted: {source}: {:?}", err.diagnostic()),
	};
	let statement = result.pop().unwrap();
	let Some(Ast::Create(create)) = statement.nodes.into_iter().next() else {
		panic!("expected CREATE");
	};
	let storage_kind = match &*create {
		AstCreate::Table(table) => return table.partition_by.clone(),
		AstCreate::Series(series) => return series.partition_by.clone(),
		AstCreate::RingBuffer(ringbuffer) => return ringbuffer.partition_by.clone(),
		AstCreate::Queue(queue) => return queue.partition_by.clone(),
		AstCreate::DurableSubscription(subscription) => return subscription.queue.partition_by.clone(),
		AstCreate::DeferredView(view) => &view.storage_kind,
		AstCreate::TransactionalView(view) => &view.storage_kind,
		AstCreate::DeferredWindowedViewGroup(group) => &group.storage_kind,
		other => panic!("statement carries no partition: {other:?}"),
	};
	match storage_kind {
		AstViewStorageKind::Table {
			partition_by,
		}
		| AstViewStorageKind::RingBuffer {
			partition_by,
			..
		}
		| AstViewStorageKind::Series {
			partition_by,
			..
		}
		| AstViewStorageKind::Queue {
			partition_by,
			..
		} => partition_by.clone(),
	}
}

fn bare(name: &str) -> AstPartitionColumn {
	AstPartitionColumn {
		name: name.to_string(),
		form: AstPartitionForm::Bare,
	}
}

fn by_id(name: &str) -> AstPartitionColumn {
	AstPartitionColumn {
		name: name.to_string(),
		form: AstPartitionForm::Id,
	}
}

fn by_value(name: &str) -> AstPartitionColumn {
	AstPartitionColumn {
		name: name.to_string(),
		form: AstPartitionForm::Value,
	}
}

#[test]
fn each_dictionary_key_form_is_carried_per_column_next_to_bare_columns() {
	// a form must stick to its own column, otherwise a neighbour is keyed by a value it does not decode.
	let declared = partition_of(
		"create table ns::t { mint: utf8, day: int32, pool: utf8 } with { partition: { by: { dictionary::value(mint), day, dictionary::id(pool) } } }",
	);

	assert_eq!(declared, vec![by_value("mint"), bare("day"), by_id("pool")]);
}

#[test]
fn a_dictionary_form_after_a_bare_column_does_not_change_the_first() {
	// the order of the list must never move a form onto another column.
	let declared = partition_of(
		"create table ns::t { mint: utf8, day: int32 } with { partition: { by: { day, dictionary::id(mint) } } }",
	);

	assert_eq!(declared, vec![bare("day"), by_id("mint")]);
}

#[test]
fn every_partitioned_object_parses_both_dictionary_forms() {
	// every object shares one partition clause, otherwise a form works on tables and is lost elsewhere.
	let by = "partition: { by: { dictionary::value(mint), dictionary::id(pool) } }";
	for source in [
		format!("create table ns::t {{ mint: utf8 }} with {{ {by} }}"),
		format!("create series ns::s {{ at: datetime, mint: utf8 }} with {{ key: at, {by} }}"),
		format!("create ringbuffer ns::r {{ mint: utf8 }} with {{ capacity: 4, {by} }}"),
		format!("create queue ns::q {{ mint: utf8 }} with {{ {by}, fifo: {{}} }}"),
		format!("create deferred view ns::v {{ mint: utf8 }} with {{ {by} }} as {{ from ns::t }}"),
		format!("create transactional view ns::v {{ mint: utf8 }} with {{ {by} }} as {{ from ns::t }}"),
		format!(
			"create deferred ringbuffer view ns::v {{ mint: utf8 }} with {{ capacity: 4, {by} }} as {{ from ns::t }}"
		),
		format!(
			"create deferred series view ns::v {{ mint: utf8 }} with {{ precision: millisecond, {by} }} as {{ from ns::t }}"
		),
		format!(
			"create deferred windowed view group ns::g {{ mint: utf8 }} with {{ {by}, members: [ {{ view: ns::g1, duration: 1s }} ] }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
		),
		format!(
			"create durable subscription ns::d {{ mint: utf8 }} with {{ queue: {{ {by} }} }} as {{ from ns::t }}"
		),
	] {
		assert_eq!(partition_of(&source), vec![by_value("mint"), by_id("pool")], "{source}");
	}
}

#[test]
fn a_bare_partition_list_parses_as_bare_columns() {
	// a bare name must stay bare, otherwise the create check cannot refuse a bare dictionary column.
	let declared = partition_of("create table ns::t { a: int32, b: int32 } with { partition: { by: { a, b } } }");

	assert_eq!(declared, vec![bare("a"), bare("b")]);
}

#[test]
fn the_old_colon_marker_is_refused_and_names_both_forms() {
	// the `name: value` form is gone, so it must never parse as a bare column or as a form.
	for marker in ["value", "id", "stored"] {
		let message = create_error(&format!(
			"create table ns::t {{ mint: utf8 }} with {{ partition: {{ by: {{ mint: {marker} }} }} }}"
		));

		assert!(message.contains("unexpected `:` after partition column `mint`"), "{marker}: {message}");
		assert!(message.contains("dictionary::id(mint) or dictionary::value(mint)"), "{marker}: {message}");
	}
}

#[test]
fn any_other_function_in_a_partition_is_refused_and_names_both_forms() {
	// only the two namespaced forms exist, otherwise a typo or a bare `id(..)` keys the column some other way.
	for column in [
		"id(mint)",
		"value(mint)",
		"foo(mint)",
		"dictionary::ids(mint)",
		"Dictionary::id(mint)",
		"dictionary::VALUE(mint)",
		"Dictionary::Value(mint)",
		"ns::dictionary::id(mint)",
		"dictionary::id",
	] {
		let message = create_error(&format!(
			"create table ns::t {{ mint: utf8 }} with {{ partition: {{ by: {{ {column} }} }} }}"
		));

		assert!(
			message.contains("expected 'dictionary::id' or 'dictionary::value' in a partition"),
			"{column}: {message}"
		);
	}
}

#[test]
fn a_dictionary_form_must_wrap_exactly_one_column() {
	// a half-written call must never parse, otherwise part of a declaration is silently dropped.
	for by in [
		"dictionary::id()",
		"dictionary::id(mint",
		"dictionary::id(mint, day)",
		"dictionary::id(dictionary::value(mint))",
		"mint: ",
		"mint: , day",
	] {
		rejected(&format!(
			"create table ns::t {{ mint: utf8, day: int32 }} with {{ partition: {{ by: {{ {by} }} }} }}"
		));
	}
}

fn durability_word(source: &str) -> Option<String> {
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(Arc::clone(&shared_source)).unwrap();
	let mut parser = Parser::new(tokens);
	let mut result = match parser.parse() {
		Ok(result) => result,
		Err(err) => panic!("the DDL must be accepted: {source}: {:?}", err.diagnostic()),
	};
	let statement = result.pop().unwrap();
	let Some(Ast::Create(create)) = statement.nodes.first() else {
		panic!("expected a CREATE statement");
	};
	let durability = match &**create {
		AstCreate::Table(table) => &table.durability,
		AstCreate::Series(series) => &series.durability,
		AstCreate::RingBuffer(ringbuffer) => &ringbuffer.durability,
		other => panic!("statement carries no durability: {other:?}"),
	};
	durability.as_ref().map(|durability| durability.word.text().to_string())
}

fn every_durable_form(with: &str) -> [String; 3] {
	let sep = if with.is_empty() {
		""
	} else {
		", "
	};
	[
		format!("create table ns::t {{ a: int32 }} with {{ time: processing{sep}{with} }}"),
		format!("create series ns::s {{ ts: datetime, a: int32 }} with {{ key: ts{sep}{with} }}"),
		format!("create ringbuffer ns::r {{ a: int32 }} with {{ capacity: 1{sep}{with} }}"),
	]
}

fn every_view_form(with: &str) -> [String; 3] {
	[
		format!("create deferred view ns::v {{ a: int32 }} with {{ {with} }} as {{ from ns::t }}"),
		format!("create transactional view ns::v {{ a: int32 }} with {{ {with} }} as {{ from ns::t }}"),
		format!(
			"create deferred windowed view group ns::g {{ a: int32 }} with {{ members: [ {{ view: ns::g1, duration: 1s, {with} }} ] }} {WINDOWED_VIEW_GROUP_STORAGE_AS}"
		),
	]
}

#[test]
fn a_written_durability_word_is_kept_for_every_object_kind() {
	// Without the word reaching the tree the compiler creates every object persistent.
	for source in every_durable_form("durability: volatile") {
		assert_eq!(durability_word(&source), Some("volatile".to_string()), "{source}");
	}
	for source in every_durable_form("durability: persistent") {
		assert_eq!(durability_word(&source), Some("persistent".to_string()), "{source}");
	}
}

#[test]
fn an_object_without_a_durability_setting_carries_no_word() {
	// Without the absent case staying absent the compiler cannot apply the persistent default.
	for source in every_durable_form("") {
		assert_eq!(durability_word(&source), None, "{source}");
	}
}

#[test]
fn a_volatile_object_without_a_ttl_parses() {
	// Without this a volatile object still needs a row ttl and the two settings are not independent.
	for source in every_durable_form("durability: volatile") {
		assert!(!source.contains("ttl"), "{source}");
		assert_eq!(durability_word(&source), Some("volatile".to_string()), "{source}");
	}
}

#[test]
fn a_durability_next_to_a_row_ttl_parses() {
	// Without both keys parsing side by side the migrations that set a ttl on a volatile table fail.
	for source in every_durable_form("durability: volatile, row: { ttl: 1h }") {
		assert_eq!(durability_word(&source), Some("volatile".to_string()), "{source}");
	}
}

#[test]
fn persistent_inside_the_row_config_is_rejected() {
	// Without the rejection the removed key is silently ignored and the object is created persistent.
	for source in every_durable_form("row: { ttl: 1h, persistent: false }") {
		let message = create_error(&source);
		assert!(message.contains("found `persistent`"), "{source}: {message}");
	}
	for source in every_view_form("row: { ttl: 1h, persistent: false }") {
		let message = create_error(&source);
		assert!(message.contains("found `persistent`"), "{source}: {message}");
	}
}

#[test]
fn a_deferred_view_with_a_durability_setting_is_rejected() {
	// Without the rejection a view looks volatile to the user while its rows still reach the log and disk.
	let [deferred, _, _] = every_view_form("durability: volatile");
	let message = create_error(&deferred);
	assert!(message.contains("found `durability`"), "{deferred}: {message}");
}

#[test]
fn a_transactional_view_with_a_durability_setting_is_rejected() {
	// Without the rejection a view looks volatile to the user while its rows still reach the log and disk.
	let [_, transactional, _] = every_view_form("durability: volatile");
	let message = create_error(&transactional);
	assert!(message.contains("found `durability`"), "{transactional}: {message}");
}

#[test]
fn a_windowed_view_group_member_with_a_durability_setting_is_rejected() {
	// Without the rejection a member looks volatile to the user while its rows still reach the log and disk.
	let [_, _, member] = every_view_form("durability: volatile");
	let message = create_error(&member);
	assert!(message.contains("found `durability`"), "{member}: {message}");
}

#[test]
fn a_key_given_twice_in_one_block_is_rejected() {
	// Without the rejection the last value silently wins and the statement does not mean what it says.
	let group = WINDOWED_VIEW_GROUP_STORAGE_AS;
	let view = QUEUE_VIEW_AS;
	let cases = [
		("durability", "create table ns::t { a: int32 } with { durability: volatile, durability: persistent }".to_string()),
		("row", "create table ns::t { a: int32 } with { row: { ttl: 1h }, row: { ttl: 2h } }".to_string()),
		("partition", "create table ns::t { a: int32 } with { partition: { by: { a } }, partition: { by: { a } } }".to_string()),
		("time", "create table ns::t { a: int32 } with { time: processing, time: processing }".to_string()),
		("capacity", "create ringbuffer ns::r { a: int32 } with { capacity: 1, capacity: 2 }".to_string()),
		("durability", "create ringbuffer ns::r { a: int32 } with { capacity: 1, durability: volatile, durability: volatile }".to_string()),
		("key", "create series ns::s { ts: datetime, a: int32 } with { key: ts, key: ts }".to_string()),
		("precision", "create series ns::s { ts: datetime, a: int32 } with { key: ts, precision: second, precision: millisecond }".to_string()),
		("durability", "create series ns::s { ts: datetime, a: int32 } with { key: ts, durability: volatile, durability: persistent }".to_string()),
		("ttl", "create table ns::t { a: int32 } with { row: { ttl: 1h, ttl: 2h } }".to_string()),
		("by", "create table ns::t { a: int32 } with { partition: { by: { a }, by: { a } } }".to_string()),
		("row", format!("create deferred view ns::v {{ a: int32 }} with {{ row: {{ ttl: 1h }}, row: {{ ttl: 2h }} }} {view}")),
		("row", format!("create transactional view ns::v {{ a: int32 }} with {{ row: {{ ttl: 1h }}, row: {{ ttl: 2h }} }} {view}")),
		("capacity", format!("create deferred ringbuffer view ns::v {{ a: int32 }} with {{ capacity: 1, capacity: 2 }} {view}")),
		("key", format!("create deferred series view ns::v {{ ts: datetime, a: int32 }} with {{ key: ts, key: ts }} {view}")),
		("members", format!("create deferred windowed view group ns::g {{ a: int32 }} with {{ members: [ {{ view: ns::g1, duration: 1s }} ], members: [ {{ view: ns::g2, duration: 2s }} ] }} {group}")),
		("retention", "create queue ns::q { id: int32 } with { fifo: {}, retention: { done: 1h }, retention: { done: 2h } }".to_string()),
		("retry", "create queue ns::q { id: int32 } with { fifo: {}, retry: { attempts: 2 }, retry: { attempts: 3 } }".to_string()),
		("ordered_by", "create queue ns::q { id: int32 } with { fifo: { ordered_by: id, ordered_by: id } }".to_string()),
		("done", "create queue ns::q { id: int32 } with { fifo: {}, retention: { done: 1h, done: 2h } }".to_string()),
		("attempts", "create queue ns::q { id: int32 } with { fifo: {}, retry: { attempts: 2, attempts: 3 } }".to_string()),
		("ttl", "create queue ns::q { id: int32 } with { deduplicate: { by: { id }, ttl: 1h, ttl: 2h } }".to_string()),
		("deduplicate", "create queue ns::q { id: int32 } with { fifo: {}, deduplicate: { by: { id } }, deduplicate: { by: { id } } }".to_string()),
		("retention", format!("create deferred queue view ns::v {{ id: int32 }} with {{ fifo: {{}}, retention: {{ done: 1h }}, retention: {{ done: 2h }} }} {view}")),
		("queue", format!("create durable subscription ns::feed {{ id: int32 }} with {{ queue: {{ fifo: {{}} }}, queue: {{ fifo: {{}} }} }} {view}")),
		("grpc", "create remote namespace far with { grpc: 'a', grpc: 'b' }".to_string()),
		("cardinality", "create relationship r on ns::a(id) references ns::b(a_id) with { cardinality: '1:1', cardinality: '1:1' }".to_string()),
	];
	for (key, source) in cases {
		let message = create_error(&source);
		let expected = format!("`{key}` must be unique, found a second `{key}`");
		assert!(message.contains(&expected), "{source}: {message}");
	}
}

#[test]
fn the_same_key_in_two_different_blocks_is_accepted() {
	// Without a fresh set per block a ttl inside row would collide with a ttl inside eviction.
	let source = "create table ns::t { a: int32 } with { row: { ttl: 1h }, eviction: { ttl: visible } }";
	let shared_source: Arc<str> = Arc::from(source);
	let mut parser = Parser::new(tokenize(Arc::clone(&shared_source)).unwrap());
	assert!(parser.parse().is_ok(), "{source}");
}
