// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::common::JoinType;

use crate::{
	ast::{
		ast::{
			Ast,
			expression::InfixOperator,
			query::{AstFrom, AstJoin, AstLiteral},
		},
		parse::Parser,
	},
	bump::Bump,
	token::tokenize,
};

#[test]
fn test_left_join_with_using() {
	let bump = Bump::new();
	let source = "left join { from namespace::orders } as orders using (id, orders.user_id)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Join(join)) = result.nodes.first() else {
		panic!("not join")
	};
	let join = &**join;

	let AstJoin::LeftJoin {
		subquery,
		using_clause,
		alias,
		..
	} = &join
	else {
		panic!("Expected LeftJoin");
	};

	assert_eq!(alias.text(), "orders");

	let first_node = subquery.statement.nodes.first().expect("Expected node in subquery");
	if let Ast::From(AstFrom::Source {
		source,
		..
	}) = first_node
	{
		assert_eq!(source.namespace[0].text(), "namespace");
		assert_eq!(source.name.text(), "orders");
	} else {
		panic!("Expected From node in subquery");
	}

	assert_eq!(using_clause.pairs.len(), 1);

	let first = &using_clause.pairs[0].first;
	assert_eq!(first.as_identifier().text(), "id");

	let Ast::Infix(second) = &*using_clause.pairs[0].second else {
		panic!("not infix")
	};
	assert_eq!(second.left.as_identifier().text(), "orders");
	assert!(matches!(second.operator, InfixOperator::AccessTable(_)));
	assert_eq!(second.right.as_identifier().text(), "user_id");
}

#[test]
fn test_left_join_with_alias() {
	let bump = Bump::new();
	let source = "left join { from test::customers } as c using (id, c.customer_id)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Join(result)) = result[0].nodes.first() else {
		panic!("not join")
	};
	let result = &**result;

	let AstJoin::LeftJoin {
		subquery,
		using_clause,
		alias,
		..
	} = &result
	else {
		panic!("Expected LeftJoin");
	};

	assert_eq!(alias.text(), "c");

	let first_node = subquery.statement.nodes.first().expect("Expected node in subquery");
	if let Ast::From(AstFrom::Source {
		source,
		..
	}) = first_node
	{
		assert_eq!(source.namespace[0].text(), "test");
		assert_eq!(source.name.text(), "customers");
	} else {
		panic!("Expected From node in subquery");
	}

	assert_eq!(using_clause.pairs.len(), 1);

	let first = &using_clause.pairs[0].first;
	assert_eq!(first.as_identifier().text(), "id");

	let Ast::Infix(second) = &*using_clause.pairs[0].second else {
		panic!("not infix")
	};
	assert_eq!(second.left.as_identifier().text(), "c");
	assert_eq!(second.right.as_identifier().text(), "customer_id");
}

#[test]
fn test_complex_query_with_aliases() {
	let bump = Bump::new();
	let source = "from test::orders left join { from test::customers } as c using (customer_id, c.id)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let statement = &result[0];
	assert_eq!(statement.nodes.len(), 2);

	let Ast::From(from) = &statement.nodes[0] else {
		panic!("not from")
	};
	match from {
		AstFrom::Source {
			source,
			..
		} => {
			assert_eq!(source.namespace[0].text(), "test");
			assert_eq!(source.name.text(), "orders");
		}
		_ => panic!("Expected Source"),
	}

	let Ast::Join(join) = &statement.nodes[1] else {
		panic!("not join")
	};
	let join = &**join;
	let AstJoin::LeftJoin {
		subquery,
		using_clause,
		alias,
		..
	} = &join
	else {
		panic!("Expected LeftJoin");
	};

	assert_eq!(alias.text(), "c");

	let first_node = subquery.statement.nodes.first().expect("Expected node in subquery");
	if let Ast::From(AstFrom::Source {
		source,
		..
	}) = first_node
	{
		assert_eq!(source.namespace[0].text(), "test");
		assert_eq!(source.name.text(), "customers");
	} else {
		panic!("Expected From node in subquery");
	}

	assert_eq!(using_clause.pairs.len(), 1);

	let first = &using_clause.pairs[0].first;
	assert_eq!(first.as_identifier().text(), "customer_id");

	let Ast::Infix(second) = &*using_clause.pairs[0].second else {
		panic!("not infix")
	};
	assert_eq!(second.left.as_identifier().text(), "c");
	assert_eq!(second.right.as_identifier().text(), "id");
}

#[test]
fn test_left_join_with_multiple_conditions() {
	let bump = Bump::new();
	let source = "left join { from orders } as o using (id, o.user_id) and (tenant, o.tenant)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Join(join)) = result.nodes.first() else {
		panic!("not join")
	};
	let join = &**join;

	let AstJoin::LeftJoin {
		subquery,
		using_clause,
		alias,
		..
	} = &join
	else {
		panic!("Expected LeftJoin");
	};

	assert_eq!(alias.text(), "o");

	let first_node = subquery.statement.nodes.first().expect("Expected node in subquery");
	if let Ast::From(AstFrom::Source {
		source,
		..
	}) = first_node
	{
		assert_eq!(source.name.text(), "orders");
	} else {
		panic!("Expected From node in subquery");
	}

	assert_eq!(using_clause.pairs.len(), 2);

	let pair1_first = &using_clause.pairs[0].first;
	assert_eq!(pair1_first.as_identifier().text(), "id");

	let Ast::Infix(pair1_second) = &*using_clause.pairs[0].second else {
		panic!("not infix")
	};
	assert_eq!(pair1_second.left.as_identifier().text(), "o");
	assert_eq!(pair1_second.right.as_identifier().text(), "user_id");

	let pair2_first = &using_clause.pairs[1].first;
	assert_eq!(pair2_first.as_identifier().text(), "tenant");

	let Ast::Infix(pair2_second) = &*using_clause.pairs[1].second else {
		panic!("not infix")
	};
	assert_eq!(pair2_second.left.as_identifier().text(), "o");
	assert_eq!(pair2_second.right.as_identifier().text(), "tenant");
}

#[test]
fn test_left_join_with_or_connector() {
	let bump = Bump::new();
	let source = "left join { from orders } as o using (id, o.user_id) or (tenant, o.tenant)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Join(join)) = result.nodes.first() else {
		panic!("not join")
	};
	let join = &**join;

	let AstJoin::LeftJoin {
		using_clause,
		..
	} = &join
	else {
		panic!("Expected LeftJoin");
	};

	assert_eq!(using_clause.pairs.len(), 2);
}

#[test]
fn test_using_with_literal_expression() {
	let bump = Bump::new();
	let source = "left join { from orders } as o using (id, o.type) and (category, 123)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Join(result)) = result[0].nodes.first() else {
		panic!("not join")
	};
	let result = &**result;

	let AstJoin::LeftJoin {
		using_clause,
		..
	} = &result
	else {
		panic!("Expected LeftJoin");
	};

	assert_eq!(using_clause.pairs.len(), 2);

	let first = &using_clause.pairs[0].first;
	assert_eq!(first.as_identifier().text(), "id");
	let Ast::Infix(second) = &*using_clause.pairs[0].second else {
		panic!("not infix")
	};
	assert_eq!(second.left.as_identifier().text(), "o");
	assert_eq!(second.right.as_identifier().text(), "type");

	let pair2_first = &using_clause.pairs[1].first;
	assert_eq!(pair2_first.as_identifier().text(), "category");
	let pair2_second = &using_clause.pairs[1].second;
	assert!(matches!(**pair2_second, Ast::Literal(AstLiteral::Number(_))));
}

#[test]
fn test_natural_join_simple() {
	let bump = Bump::new();
	let source = "natural join { from orders } as o";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Join(join)) = result.nodes.first() else {
		panic!("not join")
	};
	let join = &**join;

	match &join {
		AstJoin::NaturalJoin {
			subquery,
			join_type,
			alias,
			..
		} => {
			let first_node = subquery.statement.nodes.first().expect("Expected node in subquery");
			if let Ast::From(AstFrom::Source {
				source,
				..
			}) = first_node
			{
				assert_eq!(source.name.text(), "orders");
			} else {
				panic!("Expected From node in subquery");
			}
			assert_eq!(join_type, &None);
			assert_eq!(alias.text(), "o");
		}
		_ => panic!("Expected NaturalJoin"),
	}
}

#[test]
fn test_natural_join_with_alias() {
	let bump = Bump::new();
	let source = "natural join { from orders } as ord";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Join(join)) = result.nodes.first() else {
		panic!("not join")
	};
	let join = &**join;

	match &join {
		AstJoin::NaturalJoin {
			alias,
			..
		} => {
			assert_eq!(alias.text(), "ord");
		}
		_ => panic!("Expected NaturalJoin"),
	}
}

#[test]
fn test_natural_left_join() {
	let bump = Bump::new();
	let source = "natural left join { from orders } as o";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Join(join)) = result.nodes.first() else {
		panic!("not join")
	};
	let join = &**join;

	match &join {
		AstJoin::NaturalJoin {
			join_type,
			alias,
			..
		} => {
			assert_eq!(join_type, &Some(JoinType::Left));
			assert_eq!(alias.text(), "o");
		}
		_ => panic!("Expected NaturalJoin"),
	}
}

#[test]
fn test_natural_inner_join() {
	let bump = Bump::new();
	let source = "natural inner join { from orders } as o";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Join(join)) = result.nodes.first() else {
		panic!("not join")
	};
	let join = &**join;

	match &join {
		AstJoin::NaturalJoin {
			join_type,
			alias,
			..
		} => {
			assert_eq!(join_type, &Some(JoinType::Inner));
			assert_eq!(alias.text(), "o");
		}
		_ => panic!("Expected NaturalJoin"),
	}
}

#[test]
fn test_inner_join_with_using() {
	let bump = Bump::new();
	let source = "inner join { from orders } as o using (id, o.user_id)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Join(join)) = result.nodes.first() else {
		panic!("not join")
	};
	let join = &**join;

	let AstJoin::InnerJoin {
		subquery,
		using_clause,
		alias,
		..
	} = &join
	else {
		panic!("Expected InnerJoin");
	};

	assert_eq!(alias.text(), "o");

	let first_node = subquery.statement.nodes.first().expect("Expected node in subquery");
	if let Ast::From(AstFrom::Source {
		source,
		..
	}) = first_node
	{
		assert_eq!(source.name.text(), "orders");
	} else {
		panic!("Expected From node in subquery");
	}

	assert_eq!(using_clause.pairs.len(), 1);
}

#[test]
fn test_join_implicit_inner_with_using() {
	let bump = Bump::new();
	let source = "join { from orders } as o using (id, o.user_id)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let mut parser = Parser::new(&bump, source, tokens);
	let mut result = parser.parse().unwrap();
	assert_eq!(result.len(), 1);

	let result = result.pop().unwrap();
	let Some(Ast::Join(join)) = result.nodes.first() else {
		panic!("not join")
	};
	let join = &**join;

	let AstJoin::InnerJoin {
		using_clause,
		alias,
		..
	} = &join
	else {
		panic!("Expected InnerJoin");
	};

	assert_eq!(alias.text(), "o");
	assert_eq!(using_clause.pairs.len(), 1);
}
