// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{ops::Deref, sync::Arc};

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
fn test_as_alias_is_refused_at_as() {
	let bump = Bump::new();
	let source = "1 as one";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let error = parse(&bump, source, tokens).unwrap_err();
	assert_eq!(error.code, "AST_006");
	assert_eq!(error.fragment.text(), "as");
	assert_eq!((error.fragment.line().0, error.fragment.column().0), (1, 3));
}

#[test]
fn test_add() {
	let bump = Bump::new();
	let source = "1 + 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(node)) = left.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "1");

	assert!(matches!(operator, InfixOperator::Add(_)));

	let Ast::Literal(AstLiteral::Number(node)) = right.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_cast_infix() {
	let bump = Bump::new();
	let source = "cast(-1, int8) < cast(1, int128)";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!("not infix")
	};
	assert!(matches!(operator, InfixOperator::LessThan(_)));

	assert!(matches!(**left, Ast::Cast(_)));
	assert!(matches!(**right, Ast::Cast(_)));
}

#[test]
fn test_subtract() {
	let bump = Bump::new();
	let source = "1 - 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(node)) = left.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "1");

	assert!(matches!(operator, InfixOperator::Subtract(_)));

	let Ast::Literal(AstLiteral::Number(node)) = right.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_subtract_negative() {
	let bump = Bump::new();
	let source = "-1 -2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!("not infix")
	};

	let Ast::Literal(AstLiteral::Number(left)) = &**left else {
		panic!("not number")
	};
	assert_eq!(left.value(), "-1");

	assert!(matches!(operator, InfixOperator::Subtract(_)));

	let Ast::Literal(AstLiteral::Number(right_number)) = &**right else {
		panic!("not number")
	};
	assert_eq!(right_number.value(), "2");
}

#[test]
fn test_multiply() {
	let bump = Bump::new();
	let source = "1 * 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(node)) = left.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "1");

	assert!(matches!(operator, InfixOperator::Multiply(_)));

	let Ast::Literal(AstLiteral::Number(node)) = right.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_divide() {
	let bump = Bump::new();
	let source = "1 / 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(node)) = left.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "1");

	assert!(matches!(operator, InfixOperator::Divide(_)));

	let Ast::Literal(AstLiteral::Number(node)) = right.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_remainder() {
	let bump = Bump::new();
	let source = "1 % 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(node)) = left.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "1");

	assert!(matches!(operator, InfixOperator::Rem(_)));

	let Ast::Literal(AstLiteral::Number(node)) = right.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_greater_than() {
	let bump = Bump::new();
	let source = "1 > 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(node)) = left.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "1");

	assert!(matches!(operator, InfixOperator::GreaterThan(_)));

	let Ast::Literal(AstLiteral::Number(node)) = right.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_greater_than_or_equal() {
	let bump = Bump::new();
	let source = "1 >= 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(node)) = left.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "1");

	assert!(matches!(operator, InfixOperator::GreaterThanEqual(_)));

	let Ast::Literal(AstLiteral::Number(node)) = right.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_less_than() {
	let bump = Bump::new();
	let source = "1 < 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(node)) = left.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "1");

	assert!(matches!(operator, InfixOperator::LessThan(_)));

	let Ast::Literal(AstLiteral::Number(node)) = right.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_less_than_or_equal() {
	let bump = Bump::new();
	let source = "1 <= 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(node)) = left.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "1");

	assert!(matches!(operator, InfixOperator::LessThanEqual(_)));

	let Ast::Literal(AstLiteral::Number(node)) = right.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_equal() {
	let bump = Bump::new();
	let source = "1 == 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(node)) = left.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "1");

	assert!(matches!(operator, InfixOperator::Equal(_)));

	let Ast::Literal(AstLiteral::Number(node)) = right.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}

#[test]
fn test_not_equal() {
	let bump = Bump::new();
	let source = "1 != 2";
	let shared_source: Arc<str> = Arc::from(source);
	let tokens = tokenize(&bump, &shared_source).unwrap().into_iter().collect();
	let result = parse(&bump, source, tokens).unwrap();
	assert_eq!(result.len(), 1);

	let Some(Ast::Infix(AstInfix {
		left,
		operator,
		right,
		..
	})) = result[0].nodes.first()
	else {
		panic!()
	};

	let Ast::Literal(AstLiteral::Number(node)) = left.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "1");

	assert!(matches!(operator, InfixOperator::NotEqual(_)));

	let Ast::Literal(AstLiteral::Number(node)) = right.deref() else {
		panic!()
	};
	assert_eq!(node.value(), "2");
}
