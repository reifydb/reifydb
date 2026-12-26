// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::catalog::relationship::RelationshipCardinality;
use reifydb_rql_syntax::ast::{
	ast::{
		Ast, AstInline, AstInlineKeyedValue, AstStatement,
		control::{AstBlock, AstFor, AstLet, LetValue},
		dml::{AstAppend, AstAppendSource},
		query::{AstFrom, AstList},
	},
	identifier::{UnqualifiedIdentifier, UnresolvedObjectIdentifier},
};
use reifydb_value::fragment::Fragment;

use crate::compiler::compiler::{Compiler, CompilerError, LevelNode, ResolvedJunction, ResolvedRelation};

impl Compiler {
	pub(crate) fn emit_level_lets<'a>(
		&self,
		level: &LevelNode<'a>,
		nodes: &mut Vec<Ast>,
	) -> Result<(), CompilerError> {
		nodes.push(Ast::Let(self.build_level_let(level)?));

		for child in &level.children {
			if let Some(rel) = &child.relation
				&& let Some(j) = &rel.junction
			{
				nodes.push(Ast::Let(self.build_junction_let(child, rel, j)?));
			}
			self.emit_level_lets(child, nodes)?;
		}

		Ok(())
	}

	fn build_level_let<'a>(&self, level: &LevelNode<'a>) -> Result<AstLet, CompilerError> {
		let level_name = format!("level{}", level.index);
		let var_token = self.make_variable_token(&level_name, &self.token(level.field));
		let name = UnqualifiedIdentifier::new(var_token);
		let let_token = self.token(level.field);

		let table_fragment = Fragment::internal(&level.table_name);

		let from_node = Ast::From(AstFrom::Source {
			token: let_token.clone(),
			source: UnresolvedObjectIdentifier {
				namespace: Vec::new(),
				name: table_fragment,
				alias: None,
			},
			index_name: None,
		});

		let mut pipeline_nodes: Vec<Ast> = vec![from_node];

		if let Some(rel) = &level.relation {
			let parent_index = level.index - 1;
			let parent_level_name = format!("level{}", parent_index);
			let parent_var = self.make_variable(&parent_level_name, &self.token(level.field));

			match (rel.cardinality, &rel.junction) {
				(RelationshipCardinality::ManyToMany, Some(j)) => {
					let junction_var_name = format!("junction{}", level.index);
					let junction_var =
						self.make_variable(&junction_var_name, &self.token(level.field));
					let target_col_ident = self.identifier_ast(&rel.target_column_name);
					let in_subquery = self.subquery_var_pipe_map(
						junction_var,
						&j.target_column_name,
						&self.token(level.field),
					);
					pipeline_nodes.push(Ast::Filter(self.in_filter(
						target_col_ident,
						in_subquery,
						&self.token(level.field),
					)));
				}
				_ => {
					let target_col_ident = self.identifier_ast(&rel.target_column_name);
					let in_subquery = self.subquery_var_pipe_map(
						parent_var,
						&rel.source_column_name,
						&self.token(level.field),
					);
					pipeline_nodes.push(Ast::Filter(self.in_filter(
						target_col_ident,
						in_subquery,
						&self.token(level.field),
					)));
				}
			}
		}

		self.append_field_arguments(&mut pipeline_nodes, level.document, level.field)?;

		let statement = AstStatement {
			nodes: pipeline_nodes,
			has_pipes: true,
			is_output: false,
			rql: Fragment::None,
		};

		Ok(AstLet {
			token: let_token.clone(),
			name,
			value: LetValue::Statement(statement),
		})
	}

	fn build_junction_let<'a>(
		&self,
		level: &LevelNode<'a>,
		rel: &ResolvedRelation,
		j: &ResolvedJunction,
	) -> Result<AstLet, CompilerError> {
		let var_name = format!("junction{}", level.index);
		let var_token = self.make_variable_token(&var_name, &self.token(level.field));
		let name = UnqualifiedIdentifier::new(var_token);
		let let_token = self.token(level.field);

		let table_fragment = Fragment::internal(&j.table_name);
		let from_node = Ast::From(AstFrom::Source {
			token: let_token.clone(),
			source: UnresolvedObjectIdentifier {
				namespace: Vec::new(),
				name: table_fragment,
				alias: None,
			},
			index_name: None,
		});

		let parent_index = level.index - 1;
		let parent_level_name = format!("level{}", parent_index);
		let parent_var = self.make_variable(&parent_level_name, &self.token(level.field));

		let junction_source_col_ident = self.identifier_ast(&j.source_column_name);
		let in_subquery =
			self.subquery_var_pipe_map(parent_var, &rel.source_column_name, &self.token(level.field));
		let filter =
			Ast::Filter(self.in_filter(junction_source_col_ident, in_subquery, &self.token(level.field)));

		let statement = AstStatement {
			nodes: vec![from_node, filter],
			has_pipes: true,
			is_output: false,
			rql: Fragment::None,
		};

		Ok(AstLet {
			token: let_token.clone(),
			name,
			value: LetValue::Statement(statement),
		})
	}

	pub(crate) fn emit_for<'a>(
		&self,
		root_level: &LevelNode<'a>,
		token: &Fragment,
	) -> Result<AstFor, CompilerError> {
		let r0_var_name = format!("r{}", root_level.index);
		let for_var = self.make_variable(&r0_var_name, token);
		let level_var = self.make_variable(&format!("level{}", root_level.index), token);
		let iterable = Box::new(Ast::Variable(level_var));

		let mut body_statements: Vec<AstStatement> = Vec::new();
		for child in &root_level.children {
			self.emit_child_lets(child, &mut body_statements)?;
		}

		let inline = self.build_inline_for_level(root_level)?;
		let list_node = AstList {
			token: token.clone(),
			nodes: vec![Ast::Inline(inline)],
		};
		let rows_target = self.make_variable("rows", token);
		let append = AstAppend::IntoVariable {
			token: token.clone(),
			target: rows_target,
			source: AstAppendSource::Inline(list_node),
		};
		body_statements.push(AstStatement {
			nodes: vec![Ast::Append(append)],
			has_pipes: false,
			is_output: false,
			rql: Fragment::None,
		});

		let body = AstBlock {
			token: token.clone(),
			statements: body_statements,
		};

		Ok(AstFor {
			token: token.clone(),
			variable: for_var,
			iterable: LetValue::Expression(iterable),
			body,
		})
	}

	fn emit_child_lets<'a>(
		&self,
		level: &LevelNode<'a>,
		body_statements: &mut Vec<AstStatement>,
	) -> Result<(), CompilerError> {
		let rel = level.relation.as_ref().expect("non-root level must have a relation");
		let parent_index = level.index - 1;

		if matches!(rel.cardinality, RelationshipCardinality::ManyToMany)
			&& let Some(junction) = rel.junction.as_ref()
		{
			body_statements.push(self.let_junction_filter(level, rel, junction, parent_index)?);
		}

		body_statements.push(self.let_row_filter(level, rel, parent_index)?);

		for child in &level.children {
			self.emit_child_lets(child, body_statements)?;
		}
		Ok(())
	}

	fn let_row_filter<'a>(
		&self,
		level: &LevelNode<'a>,
		rel: &ResolvedRelation,
		parent_index: usize,
	) -> Result<AstStatement, CompilerError> {
		let var_name = format!("r{}", level.index);
		let var_token = self.make_variable_token(&var_name, &self.token(level.field));
		let name = UnqualifiedIdentifier::new(var_token);
		let let_token = self.token(level.field);

		let source_var = self.make_variable(&format!("level{}", level.index), &self.token(level.field));

		let from_var_node = Ast::From(AstFrom::Variable {
			token: let_token.clone(),
			variable: source_var,
		});

		let filter_expr = match (rel.cardinality, &rel.junction) {
			(RelationshipCardinality::ManyToMany, Some(_)) => {
				let junction_var =
					self.make_variable(&format!("j{}", level.index), &self.token(level.field));
				let in_subquery = self.subquery_var_pipe_map(
					junction_var,
					&rel.junction.as_ref().unwrap().target_column_name,
					&self.token(level.field),
				);
				let target_col = self.identifier_ast(&rel.target_column_name);
				Ast::Filter(self.in_filter(target_col, in_subquery, &self.token(level.field)))
			}
			_ => {
				let parent_var =
					self.make_variable(&format!("r{}", parent_index), &self.token(level.field));
				let parent_col_access =
					self.var_dot_col(parent_var, &rel.source_column_name, &self.token(level.field));
				let target_col = self.identifier_ast(&rel.target_column_name);
				Ast::Filter(self.eq_filter(target_col, parent_col_access, &self.token(level.field)))
			}
		};

		let statement = AstStatement {
			nodes: vec![from_var_node, filter_expr],
			has_pipes: true,
			is_output: false,
			rql: Fragment::None,
		};

		Ok(AstStatement {
			nodes: vec![Ast::Let(AstLet {
				token: let_token.clone(),
				name,
				value: LetValue::Statement(statement),
			})],
			has_pipes: false,
			is_output: false,
			rql: Fragment::None,
		})
	}

	fn let_junction_filter<'a>(
		&self,
		level: &LevelNode<'a>,
		rel: &ResolvedRelation,
		junction: &ResolvedJunction,
		parent_index: usize,
	) -> Result<AstStatement, CompilerError> {
		let var_name = format!("j{}", level.index);
		let var_token = self.make_variable_token(&var_name, &self.token(level.field));
		let name = UnqualifiedIdentifier::new(var_token);
		let let_token = self.token(level.field);

		let junction_source_var =
			self.make_variable(&format!("junction{}", level.index), &self.token(level.field));
		let from_var_node = Ast::From(AstFrom::Variable {
			token: let_token.clone(),
			variable: junction_source_var,
		});

		let parent_var = self.make_variable(&format!("r{}", parent_index), &self.token(level.field));
		let parent_col_access = self.var_dot_col(parent_var, &rel.source_column_name, &self.token(level.field));
		let junction_source_col = self.identifier_ast(&junction.source_column_name);
		let filter =
			Ast::Filter(self.eq_filter(junction_source_col, parent_col_access, &self.token(level.field)));

		let statement = AstStatement {
			nodes: vec![from_var_node, filter],
			has_pipes: true,
			is_output: false,
			rql: Fragment::None,
		};

		Ok(AstStatement {
			nodes: vec![Ast::Let(AstLet {
				token: let_token.clone(),
				name,
				value: LetValue::Statement(statement),
			})],
			has_pipes: false,
			is_output: false,
			rql: Fragment::None,
		})
	}

	fn build_inline_for_level<'a>(&self, level: &LevelNode<'a>) -> Result<AstInline, CompilerError> {
		let r_var = format!("r{}", level.index);
		let mut keyed_values: Vec<AstInlineKeyedValue> = Vec::new();

		for leaf in &level.leaves {
			let key_text = &leaf.node.response_key().node.0;
			let key_fragment = Fragment::internal(key_text);
			let key = UnqualifiedIdentifier::from_fragment(key_fragment);

			let var = self.make_variable(&r_var, &self.token(leaf));
			let value_ast = self.var_dot_col(var, &leaf.node.name.node.0, &self.token(leaf));
			let value = Box::new(value_ast);
			keyed_values.push(AstInlineKeyedValue {
				key,
				value,
			});
		}

		for child in &level.children {
			let key_text = &child.field.node.response_key().node.0;
			let key_fragment = Fragment::internal(key_text);
			let key = UnqualifiedIdentifier::from_fragment(key_fragment);

			let value_ast = match child.relation.as_ref().map(|r| r.cardinality) {
				Some(RelationshipCardinality::OneToMany)
				| Some(RelationshipCardinality::ManyToMany) => Ast::Variable(
					self.make_variable(&format!("r{}", child.index), &self.token(child.field)),
				),
				_ => Ast::Inline(self.build_inline_for_level(child)?),
			};
			let value = Box::new(value_ast);
			keyed_values.push(AstInlineKeyedValue {
				key,
				value,
			});
		}

		Ok(AstInline {
			token: self.token(level.field),
			keyed_values,
		})
	}
}
