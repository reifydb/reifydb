// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{
			Ast,
			expression::InfixOperator,
			query::{AstFrom, AstLiteral},
		},
		parse::Parser,
	},
	token::tokenize,
};

#[test]
fn test_from_shape_and_table() {
	let bump = Bump::new();
	let source = "FROM reifydb::users";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Source {
			source,
			index_name,
			..
		} => {
			assert_eq!(source.namespace[0].text(), "reifydb");
			assert_eq!(source.name.text(), "users");
			assert_eq!(index_name, &None);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_from_table_without_shape() {
	let bump = Bump::new();
	let source = "FROM users";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Source {
			source,
			index_name,
			..
		} => {
			assert!(source.namespace.is_empty());
			assert_eq!(source.name.text(), "users");
			assert_eq!(index_name, &None);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_from_static_empty() {
	let bump = Bump::new();
	let source = "FROM []";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Inline {
			list: query,
			..
		} => {
			let block = query;
			assert_eq!(block.len(), 0);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_from_static() {
	let bump = Bump::new();
	let source = "FROM [ { field: 'value' }]";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Inline {
			list,
			..
		} => {
			assert_eq!(list.len(), 1);

			let Ast::Inline(row) = &list[0] else {
				panic!("not inline")
			};
			assert_eq!(row.keyed_values.len(), 1);

			assert_eq!(row.keyed_values[0].key.text(), "field");
			let Ast::Literal(AstLiteral::Text(value_text)) = &*row.keyed_values[0].value else {
				panic!("not text")
			};
			assert_eq!(value_text.value(), "value");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_from_static_multiple() {
	let bump = Bump::new();
	let source = "FROM [ { field: 'value' },\
        { field: 'value2' }\
        ]";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Inline {
			list,
			..
		} => {
			assert_eq!(list.len(), 2);

			let Ast::Inline(row) = &list[0] else {
				panic!("not inline")
			};
			assert_eq!(row.keyed_values.len(), 1);

			assert_eq!(row.keyed_values[0].key.text(), "field");
			let Ast::Literal(AstLiteral::Text(value_text)) = &*row.keyed_values[0].value else {
				panic!("not text")
			};
			assert_eq!(value_text.value(), "value");

			let Ast::Inline(row) = &list[1] else {
				panic!("not inline")
			};
			assert_eq!(row.keyed_values.len(), 1);

			assert_eq!(row.keyed_values[0].key.text(), "field");
			let Ast::Literal(AstLiteral::Text(value_text)) = &*row.keyed_values[0].value else {
				panic!("not text")
			};
			assert_eq!(value_text.value(), "value2");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_from_with_index_directive() {
	let bump = Bump::new();
	let source = "FROM users USING user_id_pk";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Source {
			source,
			index_name,
			..
		} => {
			assert!(source.namespace.is_empty());
			assert_eq!(source.name.text(), "users");
			assert_eq!(index_name.as_ref().unwrap().text(), "user_id_pk");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_from_namespace_table_with_index_directive() {
	let bump = Bump::new();
	let source = "FROM company::employees USING employee_email_pk";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Source {
			source,
			index_name,
			..
		} => {
			assert_eq!(source.namespace[0].text(), "company");
			assert_eq!(source.name.text(), "employees");
			assert_eq!(index_name.as_ref().unwrap().text(), "employee_email_pk");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_from_table_with_alias() {
	let bump = Bump::new();
	let source = "FROM orders o";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Source {
			source,
			index_name,
			..
		} => {
			assert!(source.namespace.is_empty());
			assert_eq!(source.name.text(), "orders");
			assert_eq!(index_name, &None);
			assert_eq!(source.alias.as_ref().unwrap().text(), "o");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_from_namespace_table_with_alias() {
	let bump = Bump::new();
	let source = "FROM test::orders o";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Source {
			source,
			index_name,
			..
		} => {
			assert_eq!(source.namespace[0].text(), "test");
			assert_eq!(source.name.text(), "orders");
			assert_eq!(index_name, &None);
			assert_eq!(source.alias.as_ref().unwrap().text(), "o");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_from_static_trailing_comma() {
	let bump = Bump::new();
	let source = "FROM [ { field: 'value' }, ]";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Inline {
			list,
			..
		} => {
			assert_eq!(list.len(), 1);

			let Ast::Inline(row) = &list[0] else {
				panic!("not inline")
			};
			assert_eq!(row.keyed_values.len(), 1);

			assert_eq!(row.keyed_values[0].key.text(), "field");
			let Ast::Literal(AstLiteral::Text(value_text)) = &*row.keyed_values[0].value else {
				panic!("not text")
			};
			assert_eq!(value_text.value(), "value");
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_parse_static_with_tuples() {
	let bump = Bump::new();
	let source = "FROM [(1, \"a\"), (2, \"b\")]";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Inline {
			list,
			..
		} => {
			assert_eq!(list.len(), 2);

			let Ast::Tuple(tuple0) = &list[0] else {
				panic!("not tuple")
			};
			assert_eq!(tuple0.len(), 2);

			let Ast::Tuple(tuple1) = &list[1] else {
				panic!("not tuple")
			};
			assert_eq!(tuple1.len(), 2);
		}
		_ => unreachable!(),
	}
}

#[test]
fn test_from_generator_simple() {
	let bump = Bump::new();
	let source = "FROM series::generate { start: 1, end: 100 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Generator(generator) => {
			assert_eq!(generator.name.text(), "series::generate");
			assert_eq!(generator.nodes.len(), 2);

			let Ast::Infix(first_param) = &generator.nodes[0] else {
				panic!("not infix")
			};
			assert!(matches!(first_param.operator, InfixOperator::As(_)));
			let Ast::Literal(AstLiteral::Number(left_number)) = &*first_param.left else {
				panic!("not number")
			};
			assert_eq!(left_number.value(), "1");
			assert_eq!(first_param.right.as_identifier().text(), "start");

			let Ast::Infix(second_param) = &generator.nodes[1] else {
				panic!("not infix")
			};
			assert!(matches!(second_param.operator, InfixOperator::As(_)));
			let Ast::Literal(AstLiteral::Number(left_number)) = &*second_param.left else {
				panic!("not number")
			};
			assert_eq!(left_number.value(), "100");
			assert_eq!(second_param.right.as_identifier().text(), "end");
		}
		_ => unreachable!("Expected Generator"),
	}
}

#[test]
fn test_from_generator_complex() {
	let bump = Bump::new();
	let source = "FROM data_loader { endpoint: '/api/v1', timeout: 30 * 1000 }";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Generator(generator) => {
			assert_eq!(generator.name.text(), "data_loader");
			assert_eq!(generator.nodes.len(), 2);

			let Ast::Infix(first_param) = &generator.nodes[0] else {
				panic!("not infix")
			};
			assert!(matches!(first_param.operator, InfixOperator::As(_)));
			let Ast::Literal(AstLiteral::Text(left_text)) = &*first_param.left else {
				panic!("not text")
			};
			assert_eq!(left_text.value(), "/api/v1");
			assert_eq!(first_param.right.as_identifier().text(), "endpoint");

			let Ast::Infix(second_param) = &generator.nodes[1] else {
				panic!("not infix")
			};
			assert!(matches!(second_param.operator, InfixOperator::As(_)));

			let Ast::Infix(timeout_expr) = &*second_param.left else {
				panic!("not infix")
			};
			assert!(matches!(timeout_expr.operator, InfixOperator::Multiply(_)));
			let Ast::Literal(AstLiteral::Number(left_number)) = &*timeout_expr.left else {
				panic!("not number")
			};
			assert_eq!(left_number.value(), "30");
			let Ast::Literal(AstLiteral::Number(right_number)) = &*timeout_expr.right else {
				panic!("not number")
			};
			assert_eq!(right_number.value(), "1000");

			assert_eq!(second_param.right.as_identifier().text(), "timeout");
		}
		_ => unreachable!("Expected Generator"),
	}
}

#[test]
fn test_from_table_with_hyphens() {
	let bump = Bump::new();

	let source = "FROM my-table";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_from().unwrap();

	if let AstFrom::Source {
		source,
		..
	} = result
	{
		assert!(source.namespace.is_empty());
		assert_eq!(source.name.text(), "my-table");
	} else {
		panic!("Expected AstFrom::Source");
	}
}

#[test]
fn test_from_namespace_table_with_hyphens() {
	let bump = Bump::new();
	let source = "FROM test::even-numbers";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_from().unwrap();

	if let AstFrom::Source {
		source,
		..
	} = result
	{
		assert_eq!(source.namespace.first().map(|f| f.text()), Some("test"));
		assert_eq!(source.name.text(), "even-numbers");
	} else {
		panic!("Expected AstFrom::Source");
	}
}

#[test]
fn test_from_hyphenated_with_alias() {
	let bump = Bump::new();

	let source = "FROM my-table t";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_from().unwrap();

	if let AstFrom::Source {
		source,
		..
	} = result
	{
		assert_eq!(source.name.text(), "my-table");
		assert_eq!(source.alias.as_ref().map(|f| f.text()), Some("t"));
	} else {
		panic!("Expected AstFrom::Source");
	}
}

#[test]
fn test_from_namespace_hyphens_with_alias() {
	let bump = Bump::new();
	let source = "FROM test::even-numbers nums";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse_from().unwrap();

	if let AstFrom::Source {
		source,
		..
	} = result
	{
		assert_eq!(source.namespace.first().map(|f| f.text()), Some("test"));
		assert_eq!(source.name.text(), "even-numbers");
		assert_eq!(source.alias.as_ref().map(|f| f.text()), Some("nums"));
	} else {
		panic!("Expected AstFrom::Source");
	}
}

#[test]
fn test_from_source_named_like_the_durable_keyword() {
	let bump = Bump::new();
	let source = "from system::subscription::durable";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::From(from)) = result.nodes.first() else {
		panic!("not from")
	};

	match from {
		AstFrom::Source {
			source,
			..
		} => {
			let namespace: Vec<&str> = source.namespace.iter().map(|s| s.text()).collect();
			assert_eq!(namespace, vec!["system", "subscription"]);
			assert_eq!(source.name.text(), "durable");
		}
		_ => unreachable!(),
	}
}
