// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_frontend::{
	ast::{
		ast::{
			Ast, AstStatement,
			control::{AstLet, LetValue},
			create_view::AstSubQuery,
			expression::{
				AstInfix, AstLiteralBoolean, AstLiteralNumber, AstLiteralText, AstVariable,
				InfixOperator,
			},
			query::{AstFilter, AstFrom, AstList, AstLiteral, AstMap, AstSkip, AstTake, AstTakeValue},
		},
		identifier::UnqualifiedIdentifier,
	},
	bump::{BumpBox, BumpFragment},
	token::token::{Literal as RqlLiteral, Token as RqlToken, TokenKind as RqlTokenKind},
};

use crate::{
	ast::ast::*,
	compiler::compiler::{Compiler, CompilerError},
	token::token::{Token as GqlToken, TokenKind as GqlTokenKind},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn append_field_arguments(
		&self,
		nodes: &mut Vec<Ast<'bump>>,
		field: &AstField<'bump>,
	) -> Result<(), CompilerError> {
		let Some(args) = &field.arguments else {
			return Ok(());
		};
		for arg in args {
			match arg.name.text() {
				"where" => {
					if let AstValue::Object(fields) = &arg.value {
						for f in fields {
							nodes.push(self.compile_where_field(f)?);
						}
					}
				}
				"first" => {
					if let AstValue::Int(token) = &arg.value {
						let val = token.value().parse().unwrap_or(0);
						nodes.push(Ast::Take(AstTake {
							token: self.to_rql_token(arg.token),
							take: AstTakeValue::Literal(val),
						}));
					}
				}
				"skip" => {
					if let AstValue::Int(token) = &arg.value {
						let val = token.value().parse().unwrap_or(0);
						nodes.push(Ast::Skip(AstSkip {
							token: self.to_rql_token(arg.token),
							skip: AstTakeValue::Literal(val),
						}));
					}
				}
				_ => {}
			}
		}
		Ok(())
	}

	fn compile_where_field(&self, field: &AstObjectField<'bump>) -> Result<Ast<'bump>, CompilerError> {
		let name = field.name.text();
		let rql_token = self.to_rql_token(field.token);

		let (column_name, operator) = if let Some(stripped) = name.strip_suffix("_gt") {
			(stripped, InfixOperator::GreaterThan(rql_token))
		} else if let Some(stripped) = name.strip_suffix("_lt") {
			(stripped, InfixOperator::LessThan(rql_token))
		} else if let Some(stripped) = name.strip_suffix("_gte") {
			(stripped, InfixOperator::GreaterThanEqual(rql_token))
		} else if let Some(stripped) = name.strip_suffix("_lte") {
			(stripped, InfixOperator::LessThanEqual(rql_token))
		} else {
			(name, InfixOperator::Equal(rql_token))
		};

		let left = self.identifier_ast(column_name);

		let right = match &field.value {
			AstValue::Int(t) => Ast::Literal(AstLiteral::Number(AstLiteralNumber(self.to_rql_token(*t)))),
			AstValue::String(t) => Ast::Literal(AstLiteral::Text(AstLiteralText(self.to_rql_token(*t)))),
			AstValue::Boolean(t) => {
				Ast::Literal(AstLiteral::Boolean(AstLiteralBoolean(self.boolean_rql_token(*t))))
			}
			_ => return Err(CompilerError::UnsupportedOperation("Complex where values".to_string())),
		};

		let infix = AstInfix {
			token: rql_token,
			left: BumpBox::new_in(left, self.bump),
			operator,
			right: BumpBox::new_in(right, self.bump),
			full_fragment: BumpFragment::None,
		};

		Ok(Ast::Filter(AstFilter {
			token: rql_token,
			node: BumpBox::new_in(Ast::Infix(infix), self.bump),
			rql: "",
		}))
	}

	pub(crate) fn identifier_ast(&self, name: &str) -> Ast<'bump> {
		Ast::Identifier(UnqualifiedIdentifier::from_fragment(BumpFragment::Internal {
			text: self.bump.alloc_str(name),
		}))
	}

	pub(crate) fn make_variable_token(
		&self,
		name_without_dollar: &str,
		_gql_token: GqlToken<'bump>,
	) -> RqlToken<'bump> {
		let with_dollar = format!("${}", name_without_dollar);
		let text = self.bump.alloc_str(&with_dollar);
		RqlToken {
			kind: RqlTokenKind::Variable,
			fragment: BumpFragment::Internal {
				text,
			},
		}
	}

	pub(crate) fn make_variable(
		&self,
		name_without_dollar: &str,
		gql_token: GqlToken<'bump>,
	) -> AstVariable<'bump> {
		AstVariable {
			token: self.make_variable_token(name_without_dollar, gql_token),
		}
	}

	pub(crate) fn let_empty_list(&self, name_without_dollar: &str, gql_token: GqlToken<'bump>) -> AstLet<'bump> {
		let var_token = self.make_variable_token(name_without_dollar, gql_token);
		let name = UnqualifiedIdentifier::new(var_token);
		let let_token = self.to_rql_token(gql_token);
		let list = Ast::List(AstList {
			token: let_token,
			nodes: Vec::new(),
		});
		AstLet {
			token: let_token,
			name,
			value: LetValue::Expression(BumpBox::new_in(list, self.bump)),
		}
	}

	pub(crate) fn var_dot_col(&self, var: AstVariable<'bump>, col: &str, token: GqlToken<'bump>) -> Ast<'bump> {
		let rql_token = self.to_rql_token(token);
		let left = Ast::Variable(var);
		let right = self.identifier_ast(col);
		Ast::Infix(AstInfix {
			token: rql_token,
			left: BumpBox::new_in(left, self.bump),
			operator: InfixOperator::AccessTable(rql_token),
			right: BumpBox::new_in(right, self.bump),
			full_fragment: BumpFragment::None,
		})
	}

	pub(crate) fn eq_filter(
		&self,
		left: Ast<'bump>,
		right: Ast<'bump>,
		token: GqlToken<'bump>,
	) -> AstFilter<'bump> {
		let rql_token = self.to_rql_token(token);
		let infix = AstInfix {
			token: rql_token,
			left: BumpBox::new_in(left, self.bump),
			operator: InfixOperator::Equal(rql_token),
			right: BumpBox::new_in(right, self.bump),
			full_fragment: BumpFragment::None,
		};
		AstFilter {
			token: rql_token,
			node: BumpBox::new_in(Ast::Infix(infix), self.bump),
			rql: "",
		}
	}

	pub(crate) fn in_filter(
		&self,
		left: Ast<'bump>,
		right: Ast<'bump>,
		token: GqlToken<'bump>,
	) -> AstFilter<'bump> {
		let rql_token = self.to_rql_token(token);
		let infix = AstInfix {
			token: rql_token,
			left: BumpBox::new_in(left, self.bump),
			operator: InfixOperator::In(rql_token),
			right: BumpBox::new_in(right, self.bump),
			full_fragment: BumpFragment::None,
		};
		AstFilter {
			token: rql_token,
			node: BumpBox::new_in(Ast::Infix(infix), self.bump),
			rql: "",
		}
	}

	pub(crate) fn subquery_var_pipe_map(
		&self,
		var: AstVariable<'bump>,
		col: &str,
		token: GqlToken<'bump>,
	) -> Ast<'bump> {
		let rql_token = self.to_rql_token(token);
		let from_var = Ast::From(AstFrom::Variable {
			token: rql_token,
			variable: var,
		});
		let map_node = Ast::Map(AstMap {
			token: rql_token,
			nodes: vec![self.identifier_ast(col)],
			rql: "",
		});
		let statement = AstStatement {
			nodes: vec![from_var, map_node],
			has_pipes: true,
			is_output: false,
			rql: "",
		};
		Ast::SubQuery(AstSubQuery {
			token: rql_token,
			statement,
		})
	}

	fn boolean_rql_token(&self, gql_token: GqlToken<'bump>) -> RqlToken<'bump> {
		let kind = if gql_token.value() == "true" {
			RqlTokenKind::Literal(RqlLiteral::True)
		} else {
			RqlTokenKind::Literal(RqlLiteral::False)
		};
		RqlToken {
			kind,
			fragment: gql_token.fragment,
		}
	}

	pub(crate) fn to_rql_token(&self, gql_token: GqlToken<'bump>) -> RqlToken<'bump> {
		let kind = match gql_token.kind {
			GqlTokenKind::Name => RqlTokenKind::Identifier,
			GqlTokenKind::IntLiteral => RqlTokenKind::Literal(RqlLiteral::Number),
			GqlTokenKind::FloatLiteral => RqlTokenKind::Literal(RqlLiteral::Number),
			GqlTokenKind::StringLiteral => RqlTokenKind::Literal(RqlLiteral::Text),
			GqlTokenKind::BooleanLiteral => {
				if gql_token.value() == "true" {
					RqlTokenKind::Literal(RqlLiteral::True)
				} else {
					RqlTokenKind::Literal(RqlLiteral::False)
				}
			}
			_ => RqlTokenKind::Identifier,
		};
		RqlToken {
			kind,
			fragment: gql_token.fragment,
		}
	}
}
