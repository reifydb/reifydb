// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::ast::{
	ast::{
		Ast, AstStatement,
		control::{AstLet, LetValue},
		create_view::AstSubQuery,
		expression::{
			AstInfix, AstLiteralBoolean, AstLiteralNumber, AstLiteralText, AstVariable, InfixOperator,
		},
		query::{AstFilter, AstFrom, AstList, AstLiteral, AstMap, AstSkip, AstTake, AstTakeValue},
	},
	identifier::UnqualifiedIdentifier,
};
use reifydb_value::fragment::Fragment;

use crate::{
	compiler::compiler::{Compiler, CompilerError},
	document::{
		Document,
		executable::Field,
		position::{Pos, Positioned},
		value::{Name, Value},
	},
};

impl Compiler {
	pub(crate) fn append_field_arguments(
		&self,
		nodes: &mut Vec<Ast>,
		document: &Document,
		field: &Positioned<Field>,
	) -> Result<(), CompilerError> {
		for arg in &field.node.arguments {
			let token = fragment(&arg.name.node.0, arg.name.pos);
			match (arg.name.node.0.as_str(), &document.value(arg.value).node) {
				("where", Value::Object(fields)) => {
					for (name, value) in fields {
						nodes.push(self.compile_where_field(name, document.value(*value))?);
					}
				}
				("first", Value::Number(number)) if is_integer(number) => {
					nodes.push(Ast::Take(AstTake {
						token,
						take: AstTakeValue::Literal(number.parse().unwrap_or(0)),
					}));
				}
				("skip", Value::Number(number)) if is_integer(number) => {
					nodes.push(Ast::Skip(AstSkip {
						token,
						skip: AstTakeValue::Literal(number.parse().unwrap_or(0)),
					}));
				}
				_ => {}
			}
		}
		Ok(())
	}

	fn compile_where_field(
		&self,
		name: &Positioned<Name>,
		value: &Positioned<Value>,
	) -> Result<Ast, CompilerError> {
		let rql_token = fragment(&name.node.0, name.pos);
		let name = name.node.0.as_str();

		let (column_name, operator) = if let Some(stripped) = name.strip_suffix("_gt") {
			(stripped, InfixOperator::GreaterThan(rql_token.clone()))
		} else if let Some(stripped) = name.strip_suffix("_lt") {
			(stripped, InfixOperator::LessThan(rql_token.clone()))
		} else if let Some(stripped) = name.strip_suffix("_gte") {
			(stripped, InfixOperator::GreaterThanEqual(rql_token.clone()))
		} else if let Some(stripped) = name.strip_suffix("_lte") {
			(stripped, InfixOperator::LessThanEqual(rql_token.clone()))
		} else {
			(name, InfixOperator::Equal(rql_token.clone()))
		};

		let left = self.identifier_ast(column_name);

		let right = match &value.node {
			Value::Number(number) if is_integer(number) => {
				Ast::Literal(AstLiteral::Number(AstLiteralNumber {
					fragment: fragment(number, value.pos),
					lifted: None,
				}))
			}
			Value::String(text) => Ast::Literal(AstLiteral::Text(AstLiteralText {
				fragment: fragment(text, value.pos),
				lifted: None,
			})),
			Value::Boolean(boolean) => Ast::Literal(AstLiteral::Bool(AstLiteralBoolean {
				fragment: fragment(&boolean.to_string(), value.pos),
				lifted: None,
			})),
			_ => return Err(CompilerError::UnsupportedOperation("Complex where values".to_string())),
		};

		let infix = AstInfix {
			token: rql_token.clone(),
			left: Box::new(left),
			operator,
			right: Box::new(right),
			full_fragment: Fragment::None,
		};

		Ok(Ast::Filter(AstFilter {
			token: rql_token.clone(),
			node: Box::new(Ast::Infix(infix)),
		}))
	}

	pub(crate) fn token(&self, field: &Positioned<Field>) -> Fragment {
		let name = field.node.response_key();
		fragment(&name.node.0, name.pos)
	}

	pub(crate) fn identifier_ast(&self, name: &str) -> Ast {
		Ast::Identifier(UnqualifiedIdentifier::from_fragment(Fragment::internal(name)))
	}

	pub(crate) fn make_variable_token(&self, name_without_dollar: &str, _gql_token: &Fragment) -> Fragment {
		Fragment::internal(format!("${}", name_without_dollar))
	}

	pub(crate) fn make_variable(&self, name_without_dollar: &str, gql_token: &Fragment) -> AstVariable {
		AstVariable {
			token: self.make_variable_token(name_without_dollar, gql_token),
		}
	}

	pub(crate) fn let_empty_list(&self, name_without_dollar: &str, gql_token: &Fragment) -> AstLet {
		let var_token = self.make_variable_token(name_without_dollar, gql_token);
		let name = UnqualifiedIdentifier::new(var_token);
		let let_token = gql_token.clone();
		let list = Ast::List(AstList {
			token: let_token.clone(),
			nodes: Vec::new(),
		});
		AstLet {
			token: let_token.clone(),
			name,
			value: LetValue::Expression(Box::new(list)),
		}
	}

	pub(crate) fn var_dot_col(&self, var: AstVariable, col: &str, token: &Fragment) -> Ast {
		let rql_token = token.clone();
		let left = Ast::Variable(var);
		let right = self.identifier_ast(col);
		Ast::Infix(AstInfix {
			token: rql_token.clone(),
			left: Box::new(left),
			operator: InfixOperator::AccessTable(rql_token.clone()),
			right: Box::new(right),
			full_fragment: Fragment::None,
		})
	}

	pub(crate) fn eq_filter(&self, left: Ast, right: Ast, token: &Fragment) -> AstFilter {
		let rql_token = token.clone();
		let infix = AstInfix {
			token: rql_token.clone(),
			left: Box::new(left),
			operator: InfixOperator::Equal(rql_token.clone()),
			right: Box::new(right),
			full_fragment: Fragment::None,
		};
		AstFilter {
			token: rql_token.clone(),
			node: Box::new(Ast::Infix(infix)),
		}
	}

	pub(crate) fn in_filter(&self, left: Ast, right: Ast, token: &Fragment) -> AstFilter {
		let rql_token = token.clone();
		let infix = AstInfix {
			token: rql_token.clone(),
			left: Box::new(left),
			operator: InfixOperator::In(rql_token.clone()),
			right: Box::new(right),
			full_fragment: Fragment::None,
		};
		AstFilter {
			token: rql_token.clone(),
			node: Box::new(Ast::Infix(infix)),
		}
	}

	pub(crate) fn subquery_var_pipe_map(&self, var: AstVariable, col: &str, token: &Fragment) -> Ast {
		let rql_token = token.clone();
		let from_var = Ast::From(AstFrom::Variable {
			token: rql_token.clone(),
			variable: var,
		});
		let map_node = Ast::Map(AstMap {
			token: rql_token.clone(),
			nodes: vec![self.identifier_ast(col)],
		});
		let statement = AstStatement {
			nodes: vec![from_var, map_node],
			has_pipes: true,
			is_output: false,
			rql: Fragment::None,
		};
		Ast::SubQuery(AstSubQuery {
			token: rql_token.clone(),
			statement,
		})
	}
}

fn fragment(text: &str, pos: Pos) -> Fragment {
	Fragment::statement(text, pos.line as u32, pos.column as u32)
}

fn is_integer(number: &str) -> bool {
	!number.contains(['.', 'e', 'E'])
}
