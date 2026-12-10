// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::{
	catalog::queue::QueueColumnToCreate,
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_core::interface::catalog::queue::{
	Queue, QueueDeduplicate, QueueDispatch, QueueDone, QueueRetry, retry_attempts::RetryAttempts,
};
use reifydb_rql_frontend::{
	ast::ast::{
		column::AstColumnProperty,
		create_object::{AstCreateQueue, AstQueueDeduplicate, AstQueueDispatch, AstQueueDone, AstQueueRetry},
	},
	token::{keyword::FOREVER, token::Token},
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		constraint::{Constraint, TypeConstraint},
		duration::Duration,
	},
};

use crate::{
	convert_data_type_with_constraints,
	duration::{DurationBound, compile_duration, invalid_option},
	plan::logical::{
		Compiler, LogicalPlan,
		create::{
			column_saturation_property, node::CreateQueueNode, reject_column_default,
			reject_dictionary_on_decimal, reject_digest_partition_columns,
		},
		reserved::reject_reserved_column_name,
		time_domain::{TimeDeclaration, resolve_declared_source_time},
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_queue(
		&self,
		ast: AstCreateQueue<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		let mut columns: Vec<QueueColumnToCreate> = vec![];

		let queue_ns_segments: Vec<&str> = ast.queue.namespace.iter().map(|n| n.text()).collect();

		for col in ast.columns.into_iter() {
			reject_reserved_column_name(&col.name.to_owned())?;
			let mut constraint = convert_data_type_with_constraints(&col.ty)?;

			let name = col.name.to_owned();
			let ty_fragment = col.ty.name_fragment().to_owned();
			let fragment = Fragment::merge_all([name.clone(), ty_fragment]);

			let mut auto_increment = false;
			let mut dictionary_id = None;
			let mut properties = vec![];

			for property in &col.properties {
				match property {
					AstColumnProperty::AutoIncrement => auto_increment = true,
					AstColumnProperty::Dictionary(dict_ident) => {
						let dict_ns_segments: Vec<&str> = if dict_ident.namespace.is_empty() {
							queue_ns_segments.clone()
						} else {
							dict_ident.namespace.iter().map(|n| n.text()).collect()
						};
						let dict_name = dict_ident.name.text();

						let Some(namespace) = self
							.catalog
							.find_namespace_by_segments(tx, &dict_ns_segments)?
						else {
							return Err(CatalogError::NotFound {
								kind: CatalogObjectKind::Namespace,
								namespace: dict_ns_segments.join("::"),
								name: dict_name.to_string(),
								fragment: dict_ident.name.to_owned(),
							}
							.into());
						};

						let Some(dictionary) = self.catalog.find_dictionary_by_name(
							tx,
							namespace.id(),
							dict_name,
						)?
						else {
							return Err(CatalogError::NotFound {
								kind: CatalogObjectKind::Dictionary,
								namespace: dict_ns_segments.join("::"),
								name: dict_name.to_string(),
								fragment: dict_ident.name.to_owned(),
							}
							.into());
						};

						reject_dictionary_on_decimal(
							col.name.text(),
							&constraint.get_type(),
							col.name.to_owned(),
						)?;

						let column_type = constraint.get_type();
						if column_type != dictionary.value_type {
							return Err(CatalogError::DictionaryTypeMismatch {
								column: col.name.text().to_string(),
								column_type,
								dictionary: dict_name.to_string(),
								dictionary_value_type: dictionary.value_type,
								fragment: col.name.to_owned(),
							}
							.into());
						}

						dictionary_id = Some(dictionary.id);

						constraint = match constraint.is_optional() {
							true => TypeConstraint::optional_with_constraint(
								constraint.get_type(),
								Constraint::Dictionary(
									dictionary.id,
									dictionary.id_type,
								),
							),
							false => TypeConstraint::with_constraint(
								constraint.get_type(),
								Constraint::Dictionary(
									dictionary.id,
									dictionary.id_type,
								),
							),
						};
					}
					AstColumnProperty::Saturation(value) => {
						properties.push(column_saturation_property(value)?)
					}
					AstColumnProperty::Default(value) => return Err(reject_column_default(value)),
				}
			}

			columns.push(QueueColumnToCreate {
				name,
				fragment,
				constraint,
				properties,
				auto_increment,
				dictionary_id,
			});
		}

		let partition_by: Vec<String> = ast.partition_by.iter().map(|s| s.to_string()).collect();
		for column in &partition_by {
			if !columns.iter().any(|c| c.name.text() == column.as_str()) {
				return Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Column,
					namespace: queue_ns_segments.join("::"),
					name: column.clone(),
					fragment: Fragment::internal(column.as_str()),
				}
				.into());
			}
		}
		reject_digest_partition_columns(
			columns.iter().map(|c| (c.name.text(), c.constraint.get_type())),
			&partition_by,
		)?;

		let dispatch = compile_dispatch(&ast.dispatch, &columns, &queue_ns_segments)?;
		let deduplicate = compile_deduplicate(ast.deduplicate.as_ref(), &columns, &queue_ns_segments)?;
		let done = compile_done(ast.done.as_ref())?;
		let retry = compile_retry(ast.retry.as_ref())?;

		let time = resolve_declared_source_time(
			&TimeDeclaration::from(&ast.time_declaration),
			columns.iter().map(|c| (c.name.text(), c.constraint.get_type(), c.dictionary_id.is_some())),
			None,
		)?;

		Ok(LogicalPlan::CreateQueue(CreateQueueNode {
			queue: ast.queue,
			if_not_exists: false,
			columns,
			partition_by,
			dispatch,
			deduplicate,
			done,
			retry,
			time,
		}))
	}
}

pub(crate) fn compile_dispatch(
	ast: &AstQueueDispatch<'_>,
	columns: &[QueueColumnToCreate],
	namespace: &[&str],
) -> Result<QueueDispatch, ValueError> {
	match ast {
		AstQueueDispatch::Fifo(fifo) => {
			let ordered_by = match &fifo.ordered_by {
				Some(token) => Some(compile_column_reference(token, columns, namespace)?),
				None => None,
			};

			Ok(QueueDispatch::Fifo {
				ordered_by,
			})
		}
	}
}

fn compile_column_reference(
	token: &Token<'_>,
	columns: &[QueueColumnToCreate],
	namespace: &[&str],
) -> Result<String, ValueError> {
	let column = token.fragment.text();
	if !columns.iter().any(|c| c.name.text() == column) {
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Column,
			namespace: namespace.join("::"),
			name: column.to_string(),
			fragment: token.fragment.to_owned(),
		}
		.into());
	}
	Ok(column.to_string())
}

fn compile_deduplicate(
	ast: Option<&AstQueueDeduplicate<'_>>,
	columns: &[QueueColumnToCreate],
	namespace: &[&str],
) -> Result<Option<QueueDeduplicate>, ValueError> {
	let Some(ast) = ast else {
		return Ok(None);
	};

	if ast.by.is_empty() {
		return Err(invalid_option(&ast.token, "'by' with at least one column"));
	}

	let mut by = Vec::with_capacity(ast.by.len());
	for token in &ast.by {
		let column = token.fragment.text();
		if !columns.iter().any(|c| c.name.text() == column) {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Column,
				namespace: namespace.join("::"),
				name: column.to_string(),
				fragment: token.fragment.to_owned(),
			}
			.into());
		}
		if by.iter().any(|existing| existing == column) {
			return Err(invalid_option(token, "'by' without a repeated column"));
		}
		by.push(column.to_string());
	}

	let ttl = match &ast.ttl {
		Some(token) if token.fragment.text() == FOREVER => Duration::MAX,
		Some(token) => compile_duration(token, DurationBound::Positive, "'ttl'")?,
		None => Duration::MAX,
	};

	Ok(Some(QueueDeduplicate {
		by,
		ttl,
	}))
}

pub(crate) fn compile_done(ast: Option<&AstQueueDone<'_>>) -> Result<QueueDone, ValueError> {
	let Some(ast) = ast else {
		return Ok(QueueDone::default());
	};

	let ttl = match &ast.ttl {
		Some(token) => Some(compile_duration(token, DurationBound::Positive, "'done'")?),
		None => None,
	};

	Ok(QueueDone {
		ttl,
	})
}

pub(crate) fn compile_retry(ast: Option<&AstQueueRetry<'_>>) -> Result<QueueRetry, ValueError> {
	let Some(ast) = ast else {
		return Ok(QueueRetry::default());
	};

	let attempts = match &ast.attempts {
		Some(token) => match token.fragment.text().parse::<u32>().ok().filter(|value| *value >= 1) {
			Some(value) => value,
			None => return Err(invalid_option(token, "'attempts' of at least 1")),
		},
		None => RetryAttempts::DEFAULT.attempts(),
	};

	let backoff = match &ast.backoff {
		Some(token) => compile_duration(token, DurationBound::Positive, "'backoff'")?,
		None => Queue::RETRY_BACKOFF_DEFAULT,
	};

	Ok(QueueRetry {
		attempts,
		backoff,
	})
}
