// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod binding;
pub(crate) mod column;
pub mod deferred;
pub mod dictionary;
pub mod durable_subscription;
pub mod event;
pub mod handler;
pub mod index;
pub mod migration;
pub mod namespace;
pub(crate) mod node;
pub mod primary_key;
pub mod procedure;
pub mod property;
pub mod queue;
pub mod relationship;
pub mod ringbuffer;
pub mod series;
pub mod sink;
pub mod source;
pub mod sumtype;
pub mod table;
pub mod test;
pub mod transactional;
pub mod ttl;
pub mod windowed_view_group;

use reifydb_catalog::{
	catalog::view::ViewColumnToCreate,
	error::{CatalogError, CatalogObjectKind},
};
use reifydb_core::{
	interface::catalog::{
		partition::PartitionColumn,
		property::{ColumnPropertyKind, ColumnSaturationStrategy},
	},
	partition::PartitionError,
};
use reifydb_rql_syntax::ast::ast::{
	Ast,
	create::AstCreate,
	create_object::{AstPartitionColumn, AstPartitionForm},
	create_view::AstViewStorageKind,
	query::AstLiteral,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		constraint::{Constraint, TypeConstraint},
		value_type::ValueType,
	},
};

use crate::plan::logical::{
	Compiler, LogicalPlan,
	security::{
		CreateAuthenticationNode, CreateIdentityAttributeNode, CreateIdentityNode, CreatePolicyNode,
		CreateRoleNode,
	},
	syntax,
};

impl Compiler {
	pub(crate) fn compile_create<'bump>(
		&self,
		ast: AstCreate<'bump>,
		tx: &mut Transaction<'_>,
	) -> Result<LogicalPlan<'bump>, ValueError> {
		match ast {
			AstCreate::DeferredView(node) => self.compile_deferred_view(node, tx),
			AstCreate::DeferredWindowedViewGroup(node) => {
				self.compile_deferred_windowed_view_group(node, tx)
			}
			AstCreate::DurableSubscription(node) => self.compile_durable_subscription(node, tx),
			AstCreate::TransactionalView(node) => self.compile_transactional_view(node, tx),
			AstCreate::Namespace(node) => self.compile_create_namespace(node),
			AstCreate::RemoteNamespace(node) => self.compile_create_remote_namespace(node),
			AstCreate::Series(node) => self.compile_create_series(node, tx),
			AstCreate::Table(node) => self.compile_create_table(node, tx),
			AstCreate::RingBuffer(node) => self.compile_create_ringbuffer(node, tx),
			AstCreate::Queue(node) => self.compile_create_queue(node, tx),
			AstCreate::Dictionary(node) => self.compile_create_dictionary(node),
			AstCreate::Enum(node) => self.compile_create_sumtype(node),
			AstCreate::Index(node) => self.compile_create_index(node),
			AstCreate::PrimaryKey(node) => self.compile_create_primary_key(node, tx),
			AstCreate::ColumnProperty(node) => self.compile_create_column_property(node, tx),
			AstCreate::Procedure(node) => self.compile_create_procedure(node),
			AstCreate::Event(node) => self.compile_create_event(node),
			AstCreate::Handler(node) => self.compile_create_handler(node),
			AstCreate::Identity(node) => Ok(LogicalPlan::CreateIdentity(CreateIdentityNode {
				name: node.name.to_owned(),
				kind: node.kind,
				entries: node.entries,
			})),
			AstCreate::IdentityAttribute(node) => {
				Ok(LogicalPlan::CreateIdentityAttribute(CreateIdentityAttributeNode {
					name: node.name.to_owned(),
					value_type: node.value_type,
				}))
			}
			AstCreate::Authentication(node) => {
				Ok(LogicalPlan::CreateAuthentication(CreateAuthenticationNode {
					user: node.user.to_owned(),
					entries: node.entries,
				}))
			}
			AstCreate::Role(node) => Ok(LogicalPlan::CreateRole(CreateRoleNode {
				name: node.name.to_owned(),
			})),
			AstCreate::AuthenticationMethod(node) => self.compile_create_authentication_method(node),
			AstCreate::Policy(node) => Ok(LogicalPlan::CreatePolicy(CreatePolicyNode {
				name: node.name.map(|f| f.to_owned()),
				target_type: node.target_type,
				scope: node.scope,
				operations: node.operations,
			})),
			AstCreate::Migration(node) => self.compile_create_migration(node),
			AstCreate::Test(node) => self.compile_create_test(node),
			AstCreate::Source(node) => self.compile_create_source(node),
			AstCreate::Sink(node) => self.compile_create_sink(node),
			AstCreate::Binding(node) => self.compile_create_binding(node),
			AstCreate::Relationship(node) => self.compile_create_relationship(node, tx),
		}
	}
}

pub(crate) fn column_saturation_property(value: &Ast<'_>) -> Result<ColumnPropertyKind, ValueError> {
	if matches!(value, Ast::Literal(AstLiteral::None(_))) {
		return Ok(ColumnPropertyKind::Saturation(ColumnSaturationStrategy::None));
	}
	if value.is_identifier() && value.as_identifier().text() == "error" {
		return Ok(ColumnPropertyKind::Saturation(ColumnSaturationStrategy::Error));
	}
	Err(invalid_column_property(value, format!("Unknown saturation strategy: {}", value.token().fragment.text())))
}

pub(crate) fn reject_dictionary_on_decimal(column: &str, ty: &ValueType, fragment: Fragment) -> Result<(), ValueError> {
	if matches!(ty, ValueType::Decimal { .. }) {
		return Err(CatalogError::DictionaryColumnUnsupported {
			column: column.to_string(),
			ty: ty.clone(),
			fragment,
		}
		.into());
	}
	Ok(())
}

pub(crate) fn reject_column_default(value: &Ast<'_>) -> ValueError {
	invalid_column_property(value, "Column defaults are not supported".to_string())
}

fn invalid_column_property(value: &Ast<'_>, message: String) -> ValueError {
	ValueError::from(TypeError::Ast {
		kind: AstErrorKind::InvalidColumnProperty,
		message,
		fragment: value.token().fragment.to_owned(),
	})
}

pub(crate) fn check_view_partition(
	columns: &[ViewColumnToCreate],
	storage_kind: &AstViewStorageKind,
	view_ns_segments: &[&str],
) -> Result<(), ValueError> {
	let partition_by: &[AstPartitionColumn] = match storage_kind {
		AstViewStorageKind::Table {
			partition_by,
		} => partition_by,
		AstViewStorageKind::RingBuffer {
			partition_by,
			..
		} => partition_by,
		AstViewStorageKind::Series {
			partition_by,
			..
		} => partition_by,
		AstViewStorageKind::Queue {
			partition_by,
			..
		} => {
			reject_value_mode_on_queue(partition_by)?;
			partition_by
		}
	};

	check_partition_columns(columns, partition_by, view_ns_segments)
}

pub(crate) fn check_partition_columns(
	columns: &[ViewColumnToCreate],
	partition_by: &[AstPartitionColumn],
	view_ns_segments: &[&str],
) -> Result<(), ValueError> {
	for pb_col in partition_by {
		if !columns.iter().any(|c| c.name.text() == pb_col.name.as_str()) {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Column,
				namespace: view_ns_segments.join("::"),
				name: pb_col.name.clone(),
				fragment: Fragment::internal(pb_col.name.as_str()),
			}
			.into());
		}
	}
	reject_unsupported_partition_columns(
		columns.iter().map(|c| (c.name.text(), &c.constraint, c.dictionary_id.is_some())),
		partition_by,
	)
}

pub(crate) fn reject_unsupported_partition_columns<'a>(
	columns: impl Iterator<Item = (&'a str, &'a TypeConstraint, bool)>,
	partition_by: &[AstPartitionColumn],
) -> Result<(), ValueError> {
	for (name, constraint, dictionary) in columns {
		let Some(declared) = partition_by.iter().find(|pb| pb.name == name) else {
			continue;
		};
		let ty = match (declared.form, dictionary) {
			(AstPartitionForm::Bare, true) => {
				return Err(PartitionError::BareDictionaryColumn {
					column: name.to_string(),
					fragment: Fragment::internal(name),
				}
				.into());
			}
			(AstPartitionForm::Id, false) => return Err(key_form_on_plain_column(name, "id")),
			(AstPartitionForm::Value, false) => return Err(key_form_on_plain_column(name, "value")),
			(AstPartitionForm::Value, true) => decoded_key_type(constraint),
			(AstPartitionForm::Bare | AstPartitionForm::Id, _) => partition_key_type(constraint),
		};
		if holds_unsupported_partition_type(&ty) {
			return Err(PartitionError::UnsupportedPartitionColumn {
				column: name.to_string(),
				ty,
				fragment: Fragment::internal(name),
			}
			.into());
		}
	}
	Ok(())
}

pub(crate) fn catalog_partition_by(partition_by: &[AstPartitionColumn]) -> Vec<PartitionColumn> {
	partition_by.iter().map(syntax::partition_column).collect()
}

pub(crate) fn reject_value_mode_on_queue(partition_by: &[AstPartitionColumn]) -> Result<(), ValueError> {
	match partition_by.iter().find(|declared| declared.form == AstPartitionForm::Value) {
		Some(declared) => Err(PartitionError::ValueModeOnQueue {
			column: declared.name.clone(),
			fragment: Fragment::internal(declared.name.as_str()),
		}
		.into()),
		None => Ok(()),
	}
}

fn key_form_on_plain_column(name: &str, form: &str) -> ValueError {
	PartitionError::KeyFormOnPlainColumn {
		column: name.to_string(),
		form: form.to_string(),
		fragment: Fragment::internal(name),
	}
	.into()
}

fn partition_key_type(constraint: &TypeConstraint) -> ValueType {
	match constraint.constraint() {
		Some(Constraint::SumType(id)) => ValueType::enum_named(id.to_string()),
		_ => constraint.get_type(),
	}
}

fn decoded_key_type(constraint: &TypeConstraint) -> ValueType {
	match constraint.get_type() {
		ValueType::DictionaryId(decoded) => decoded.spec().value_type,
		declared => declared,
	}
}

fn holds_unsupported_partition_type(ty: &ValueType) -> bool {
	match ty {
		ValueType::Digest {
			..
		}
		| ValueType::Any
		| ValueType::Enum(_)
		| ValueType::Record(_) => true,
		ValueType::List(element) => holds_unsupported_partition_type(&element.spec().value_type),
		ValueType::Tuple(elements) => {
			elements.elements().iter().any(|spec| holds_unsupported_partition_type(&spec.value_type))
		}
		_ => false,
	}
}

#[cfg(test)]
mod tests;
