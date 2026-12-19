// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use bumpalo::Bump;

use crate::{
	ast::{
		ast::{
			Ast,
			expression::{AstInfix, InfixOperator},
			query::AstLiteral,
		},
		parse::parse,
	},
	token::tokenize,
};

#[test]
fn test_empty_tuple() {
	let bump = Bump::new();
	let source = "()";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Tuple(node)) = result[0].nodes.first() else {
		panic!("not tuple")
	};
	assert!(node.nodes.is_empty());
}

#[test]
fn test_tuple_with_number() {
	let bump = Bump::new();
	let source = "(9924)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Tuple(node)) = result[0].nodes.first() else {
		panic!("not tuple")
	};
	let Some(node) = node.nodes.first() else {
		panic!()
	};
	let Ast::Literal(AstLiteral::Number(number)) = &node else {
		panic!()
	};
	assert_eq!(number.value(), "9924");
}

#[test]
fn test_nested_tuple() {
	let bump = Bump::new();
	let source = "(1 * ( 2 + 3 ))";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Tuple(node)) = result[0].nodes.first() else {
		panic!("not tuple")
	};
	let Some(node) = node.nodes.first() else {
		panic!()
	};
	let Ast::Infix(AstInfix {
		left,
		right,
		..
	}) = &node
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(left)) = &left.as_ref() else {
		panic!()
	};
	assert_eq!(left.value(), "1");

	let Ast::Tuple(node) = &**right else {
		panic!("not tuple")
	};
	let Some(node) = node.nodes.first() else {
		panic!()
	};
	let Ast::Infix(AstInfix {
		left,
		right,
		..
	}) = node
	else {
		panic!("not infix")
	};

	let Ast::Literal(AstLiteral::Number(left)) = &left.as_ref() else {
		panic!()
	};
	assert_eq!(left.value(), "2");

	let Ast::Literal(AstLiteral::Number(right)) = &right.as_ref() else {
		panic!()
	};
	assert_eq!(right.value(), "3");
}

#[test]
fn test_tuple_with_identifier() {
	let bump = Bump::new();
	let source = "(u)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Tuple(node)) = result[0].nodes.first() else {
		panic!("not tuple")
	};
	let Some(node) = node.nodes.first() else {
		panic!()
	};
	let Ast::Identifier(node) = node else {
		panic!()
	};
	assert_eq!(node.text(), "u");
}

#[test]
fn test_tuple_with_identifier_and_type() {
	let bump = Bump::new();
	let source = "(u: Bool)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Tuple(node)) = result[0].nodes.first() else {
		panic!("not tuple")
	};
	let Some(node) = node.nodes.first() else {
		panic!()
	};
	let Ast::Infix(AstInfix {
		left,
		right,
		..
	}) = &node
	else {
		panic!()
	};

	let identifier = &left.as_identifier();
	assert_eq!(identifier.text(), "u");

	let dat_type = &right.as_identifier();
	assert_eq!(dat_type.text(), "Bool");
}

#[test]
fn test_tuple_with_multiple_identifiers() {
	let bump = Bump::new();
	let source = "(u,v)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Tuple(node)) = result[0].nodes.first() else {
		panic!("not tuple")
	};

	let Some(Ast::Identifier(u_node)) = &node.nodes.first() else {
		panic!()
	};
	assert_eq!(u_node.text(), "u");

	let Some(Ast::Identifier(v_node)) = &node.nodes.last() else {
		panic!()
	};
	assert_eq!(v_node.text(), "v");
}

#[test]
fn test_tuple_with_identifiers_and_types() {
	let bump = Bump::new();
	let source = "(u: Bool, v: Text)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Tuple(node)) = result[0].nodes.first() else {
		panic!("not tuple")
	};

	let Some(u_node) = node.nodes.first() else {
		panic!()
	};
	let Ast::Infix(AstInfix {
		left,
		right,
		..
	}) = &u_node
	else {
		panic!()
	};
	let Ast::Identifier(identifier) = &left.as_ref() else {
		panic!()
	};
	assert_eq!(identifier.text(), "u");
	let Ast::Identifier(ty) = &right.as_ref() else {
		panic!()
	};
	assert_eq!(ty.text(), "Bool");

	let Some(v_node) = node.nodes.last() else {
		panic!()
	};
	let Ast::Infix(AstInfix {
		left,
		right,
		..
	}) = &v_node
	else {
		panic!()
	};
	let Ast::Identifier(identifier) = &left.as_ref() else {
		panic!()
	};
	assert_eq!(identifier.text(), "v");
	let Ast::Identifier(identifier) = &right.as_ref() else {
		panic!()
	};
	assert_eq!(identifier.text(), "Text");
}

#[test]
fn test_tuple_with_identifiers_and_declaration() {
	let bump = Bump::new();
	let source = "(u = 1, v = 2)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Tuple(node)) = result[0].nodes.first() else {
		panic!("not tuple")
	};

	let Some(u_node) = node.nodes.first() else {
		panic!()
	};
	let Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	}) = &u_node
	else {
		panic!()
	};
	let Ast::Identifier(identifier) = &left.as_ref() else {
		panic!()
	};
	assert_eq!(identifier.text(), "u");
	assert!(matches!(operator, InfixOperator::Assign(_)));
	let Ast::Literal(AstLiteral::Number(number)) = right.as_ref() else {
		panic!()
	};
	assert_eq!(number.value(), "1");

	let Some(v_node) = node.nodes.last() else {
		panic!()
	};
	let Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	}) = &v_node
	else {
		panic!()
	};
	let Ast::Identifier(identifier) = &left.as_ref() else {
		panic!()
	};
	assert_eq!(identifier.text(), "v");
	assert!(matches!(operator, InfixOperator::Assign(_)));
	let Ast::Literal(AstLiteral::Number(number)) = right.as_ref() else {
		panic!()
	};
	assert_eq!(number.value(), "2");
}

#[test]
fn test_tuple_named_args_unaffected_by_variable_assign() {
	let bump = Bump::new();
	let source = "(u = 1, v = 2)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Tuple(node)) = result[0].nodes.first() else {
		panic!("not tuple")
	};

	for entry in &node.nodes {
		assert!(matches!(entry, Ast::Infix(AstInfix { left, operator, .. })
				if matches!(left.as_ref(), Ast::Identifier(_))
					&& matches!(operator, InfixOperator::Assign(_))));
	}
}

#[test]
fn test_multiline_tuple() {
	let bump = Bump::new();
	let source = r#"(
        u: Bool,
        v: Text
        )"#;
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Tuple(node)) = result[0].nodes.first() else {
		panic!("not tuple")
	};

	let Some(u_node) = node.nodes.first() else {
		panic!()
	};
	let Ast::Infix(AstInfix {
		left,
		right,
		..
	}) = &u_node
	else {
		panic!()
	};
	let Ast::Identifier(identifier) = &left.as_ref() else {
		panic!()
	};
	assert_eq!(identifier.text(), "u");
	let Ast::Identifier(identifier) = &right.as_ref() else {
		panic!()
	};
	assert_eq!(identifier.text(), "Bool");

	let Some(v_node) = node.nodes.last() else {
		panic!()
	};
	let Ast::Infix(AstInfix {
		left,
		right,
		..
	}) = &v_node
	else {
		panic!()
	};
	let Ast::Identifier(identifier) = &left.as_ref() else {
		panic!()
	};
	assert_eq!(identifier.text(), "v");
	let Ast::Identifier(identifier) = &right.as_ref() else {
		panic!()
	};
	assert_eq!(identifier.text(), "Text");
}

#[test]
fn test_regression() {
	let bump = Bump::new();
	let source = "(-1 -2)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Tuple(node)) = result[0].nodes.first() else {
		panic!("not tuple")
	};
	assert_eq!(node.nodes.len(), 1);

	let Ast::Infix(infix) = &node.nodes[0] else {
		panic!("not infix")
	};

	let Ast::Literal(AstLiteral::Number(left_number)) = &*infix.left else {
		panic!("not number")
	};
	assert_eq!(left_number.value(), "-1");

	assert!(matches!(infix.operator, InfixOperator::Subtract(_)));

	let Ast::Literal(AstLiteral::Number(right_number)) = &*infix.right else {
		panic!("not number")
	};
	assert_eq!(right_number.value(), "2");
}
