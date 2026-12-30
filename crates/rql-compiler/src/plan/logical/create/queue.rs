// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{
	catalog::queue::QueueColumnToCreate,
	error::{CatalogError, kind::CatalogObjectKind},
};
use reifydb_model::interface::catalog::queue::{
	Queue, QueueDeduplicate, QueueDispatch, QueueDone, QueueRetry, retry_attempts::RetryAttempts,
};
use reifydb_rql_expression_compile::convert::convert_data_type_with_constraints;
use reifydb_rql_plan::logical::{LogicalPlan, create::CreateQueueNode};
use reifydb_rql_syntax::{
	ast::ast::create_object::{AstCreateQueue, AstQueueDeduplicate, AstQueueDispatch, AstQueueDone, AstQueueRetry},
	token::keyword::FOREVER,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, value::duration::Duration};

use crate::{
	duration::{DurationBound, compile_duration, invalid_option},
	plan::logical::{
		Compiler,
		create::{
			catalog_partition_by, column::ColumnOwner, reject_unsupported_partition_columns,
			reject_value_mode_on_queue,
		},
		reserved::reject_reserved_column_name,
		time_domain::{TimeDeclaration, resolve_declared_source_time},
	},
};

impl Compiler {
	pub(crate) fn compile_create_queue(
		&self,
		ast: AstCreateQueue,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan, ValueError> {
		let mut columns: Vec<QueueColumnToCreate> = vec![];

		let queue_ns_segments: Vec<&str> = ast.queue.namespace.iter().map(|n| n.text()).collect();

		for col in ast.columns.into_iter() {
			reject_reserved_column_name(&col.name.to_owned())?;
			self.refuse_enum_column(tx, &col, &CatalogObjectKind::Queue)?;
			let constraint = convert_data_type_with_constraints(&col.ty)?;

			let name = col.name.to_owned();
			let ty_fragment = col.ty.name_fragment().to_owned();
			let fragment = Fragment::merge_all([name.clone(), ty_fragment]);
			let settings =
				self.column_settings(tx, &col, constraint, &queue_ns_segments, ColumnOwner::Queue)?;

			columns.push(QueueColumnToCreate {
				name,
				fragment,
				constraint: settings.constraint,
				properties: settings.properties,
				auto_increment: settings.auto_increment,
				dictionary_id: settings.dictionary_id,
			});
		}

		let partition_by = catalog_partition_by(&ast.partition_by);
		for column in &ast.partition_by {
			if !columns.iter().any(|c| c.name.text() == column.name.as_str()) {
				return Err(CatalogError::NotFound {
					kind: CatalogObjectKind::Column,
					namespace: queue_ns_segments.join("::"),
					name: column.name.clone(),
					fragment: Fragment::internal(column.name.as_str()),
				}
				.into());
			}
		}
		reject_value_mode_on_queue(&ast.partition_by)?;
		reject_unsupported_partition_columns(
			columns.iter().map(|c| (c.name.text(), &c.constraint, c.dictionary_id.is_some())),
			&ast.partition_by,
		)?;

		let dispatch = compile_dispatch(&ast.dispatch, &columns, &queue_ns_segments)?;
		let deduplicate = compile_deduplicate(ast.deduplicate.as_ref(), &columns, &queue_ns_segments)?;
		let done = compile_done(ast.done.as_ref())?;
		let retry = compile_retry(ast.retry.as_ref())?;

		let time = resolve_declared_source_time(
			&TimeDeclaration::from(&ast.time_declaration),
			columns.iter().map(|c| (c.name.text(), c.constraint.get_type(), c.dictionary_id.is_some())),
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
	ast: &AstQueueDispatch,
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
	token: &Fragment,
	columns: &[QueueColumnToCreate],
	namespace: &[&str],
) -> Result<String, ValueError> {
	let column = token.text();
	if !columns.iter().any(|c| c.name.text() == column) {
		return Err(CatalogError::NotFound {
			kind: CatalogObjectKind::Column,
			namespace: namespace.join("::"),
			name: column.to_string(),
			fragment: token.clone(),
		}
		.into());
	}
	Ok(column.to_string())
}

fn compile_deduplicate(
	ast: Option<&AstQueueDeduplicate>,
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
		let column = token.text();
		if !columns.iter().any(|c| c.name.text() == column) {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Column,
				namespace: namespace.join("::"),
				name: column.to_string(),
				fragment: token.to_owned(),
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

pub(crate) fn compile_done(ast: Option<&AstQueueDone>) -> Result<QueueDone, ValueError> {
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

pub(crate) fn compile_retry(ast: Option<&AstQueueRetry>) -> Result<QueueRetry, ValueError> {
	let Some(ast) = ast else {
		return Ok(QueueRetry::default());
	};

	let attempts = match &ast.attempts {
		Some(token) => match token.text().parse::<u32>().ok().filter(|value| *value >= 1) {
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
