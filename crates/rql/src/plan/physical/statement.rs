// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	error::diagnostic::catalog::{index_not_supported, namespace_not_found},
	interface::resolved::ResolvedNamespace,
};
use reifydb_rql_frontend::bump::BumpBox;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, fragment::Fragment, return_error};

use crate::{
	nodes,
	plan::{
		logical,
		logical::LogicalPlan,
		physical::{Compiler, PhysicalPlan},
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_statement(
		&mut self,
		rx: &mut Transaction<'_>,
		plan: LogicalPlan<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		match plan {
			LogicalPlan::CreateNamespace(create) => self.compile_create_namespace(rx, create),

			LogicalPlan::CreateRemoteNamespace(create) => self.compile_create_remote_namespace(rx, create),

			LogicalPlan::CreateTable(create) => self.compile_create_table(rx, create),

			LogicalPlan::CreateRingBuffer(create) => self.compile_create_ringbuffer(rx, create),

			LogicalPlan::CreateQueue(create) => self.compile_create_queue(rx, create),

			LogicalPlan::CreateDeferredView(create) => self.compile_create_deferred(rx, create),

			LogicalPlan::CreateDeferredWindowedViewGroup(create) => {
				self.compile_create_deferred_windowed_view_group(rx, create)
			}

			LogicalPlan::CreateDurableSubscription(create) => {
				self.compile_create_durable_subscription(rx, create)
			}

			LogicalPlan::CreateTransactionalView(create) => self.compile_create_transactional(rx, create),

			LogicalPlan::CreateDictionary(create) => self.compile_create_dictionary(rx, create),

			LogicalPlan::CreateSumType(create) => self.compile_create_sumtype(rx, create),

			LogicalPlan::AlterSequence(alter) => self.compile_alter_sequence(rx, alter),

			LogicalPlan::CreatePrimaryKey(create) => self.compile_create_primary_key(rx, create),

			LogicalPlan::CreateColumnProperty(create) => self.compile_create_column_property(rx, create),

			LogicalPlan::CreateProcedure(create) => self.compile_create_procedure(rx, create),

			LogicalPlan::CreateTest(create) => self.compile_create_test(rx, create),

			LogicalPlan::RunTests(scope) => self.compile_run_tests(rx, scope),

			LogicalPlan::CreateSeries(create) => self.compile_create_series(rx, create),

			LogicalPlan::CreateEvent(create) => self.compile_create_event(rx, create),

			LogicalPlan::CreateSource(create) => self.compile_create_source(rx, create),

			LogicalPlan::CreateSink(create) => self.compile_create_sink(rx, create),

			LogicalPlan::CreateBinding(create) => self.compile_create_binding(rx, create),

			LogicalPlan::CreateRelationship(create) => {
				self.compile_create_relationship(rx, BumpBox::into_inner(create))
			}

			LogicalPlan::CreateMigration(create) => self.compile_create_migration(create),

			LogicalPlan::Migrate(node) => {
				return Ok(PhysicalPlan::Migrate(nodes::MigrateNode {
					target: node.target,
				}));
			}

			LogicalPlan::RollbackMigration(node) => {
				return Ok(PhysicalPlan::RollbackMigration(nodes::RollbackMigrationNode {
					target: node.target,
				}));
			}

			LogicalPlan::Dispatch(dispatch) => self.compile_dispatch(rx, dispatch),

			LogicalPlan::AlterTable(alter) => self.compile_alter_table(rx, alter),

			LogicalPlan::AlterRemoteNamespace(alter) => self.compile_alter_remote_namespace(alter),

			LogicalPlan::DropNamespace(drop) => self.compile_drop_namespace(rx, drop),
			LogicalPlan::DropTable(drop) => self.compile_drop_table(rx, drop),
			LogicalPlan::DropView(drop) => self.compile_drop_view(rx, drop),
			LogicalPlan::DropRingBuffer(drop) => self.compile_drop_ringbuffer(rx, drop),
			LogicalPlan::DropQueue(drop) => self.compile_drop_queue(rx, drop),
			LogicalPlan::DropDictionary(drop) => self.compile_drop_dictionary(rx, drop),
			LogicalPlan::DropSumType(drop) => self.compile_drop_sumtype(rx, drop),
			LogicalPlan::DropSeries(drop) => self.compile_drop_series(rx, drop),
			LogicalPlan::DropSource(drop) => self.compile_drop_source(rx, drop),
			LogicalPlan::DropSink(drop) => self.compile_drop_sink(rx, drop),
			LogicalPlan::DropWindowedViewGroup(drop) => self.compile_drop_windowed_view_group(rx, drop),
			LogicalPlan::DropDurableSubscription(drop) => self.compile_drop_durable_subscription(rx, drop),
			LogicalPlan::DropProcedure(drop) => self.compile_drop_procedure(rx, drop),
			LogicalPlan::DropHandler(drop) => self.compile_drop_handler(rx, drop),
			LogicalPlan::DropTest(drop) => self.compile_drop_test(rx, drop),
			LogicalPlan::DropBinding(drop) => self.compile_drop_binding(rx, drop),
			LogicalPlan::DropRelationship(drop) => self.compile_drop_relationship(rx, drop),

			LogicalPlan::CreateIdentity(node) => self.compile_create_identity(node),
			LogicalPlan::AlterIdentity(node) => self.compile_alter_identity(node),
			LogicalPlan::CreateIdentityAttribute(node) => self.compile_create_identity_attribute(node),
			LogicalPlan::CreateRole(node) => {
				return Ok(PhysicalPlan::CreateRole(nodes::security::CreateRoleNode {
					name: self.interner.intern_fragment(&node.name),
				}));
			}
			LogicalPlan::Grant(node) => self.compile_grant(node),
			LogicalPlan::Revoke(node) => self.compile_revoke(node),
			LogicalPlan::DropIdentity(node) => self.compile_drop_identity(node),
			LogicalPlan::DropIdentityAttribute(node) => self.compile_drop_identity_attribute(node),
			LogicalPlan::DropRole(node) => self.compile_drop_role(node),
			LogicalPlan::CreateAuthentication(node) => self.compile_create_authentication(node),
			LogicalPlan::DropAuthentication(node) => self.compile_drop_authentication(node),
			LogicalPlan::CreatePolicy(node) => self.compile_create_policy(rx, node),
			LogicalPlan::AlterPolicy(node) => self.compile_alter_policy(node),
			LogicalPlan::DropPolicy(node) => self.compile_drop_policy(node),
			LogicalPlan::CreateAuthenticationMethod(node) => {
				self.compile_create_authentication_method(node)
			}
			LogicalPlan::AlterAuthenticationMethod(node) => self.compile_alter_authentication_method(node),
			LogicalPlan::DropAuthenticationMethod(node) => self.compile_drop_authentication_method(node),

			LogicalPlan::AssertBlock(node) => self.compile_assert_block(node),

			LogicalPlan::InsertTable(insert) => self.compile_insert_table(rx, insert),

			LogicalPlan::InsertRingBuffer(insert_rb) => self.compile_insert_ring_buffer(rx, insert_rb),

			LogicalPlan::InsertQueue(insert_queue) => self.compile_insert_queue(rx, insert_queue),

			LogicalPlan::InsertDictionary(insert_dict) => self.compile_insert_dictionary(rx, insert_dict),

			LogicalPlan::InsertSeries(insert_series) => self.compile_insert_series(rx, insert_series),

			LogicalPlan::Declare(declare_node) => self.compile_declare(rx, declare_node),

			LogicalPlan::Assign(assign_node) => self.compile_assign(rx, assign_node),

			LogicalPlan::Append(logical::AppendNode::IntoVariable {
				target,
				source,
			}) => self.compile_append(rx, target, source),

			LogicalPlan::Conditional(conditional_node) => self.compile_conditional(rx, conditional_node),

			LogicalPlan::Loop(loop_node) => self.compile_loop(rx, loop_node),

			LogicalPlan::While(while_node) => self.compile_while(rx, while_node),

			LogicalPlan::For(for_node) => self.compile_for(rx, for_node),

			LogicalPlan::Break => {
				return Ok(PhysicalPlan::Break);
			}

			LogicalPlan::Continue => {
				return Ok(PhysicalPlan::Continue);
			}

			LogicalPlan::DefineFunction(def_node) => self.compile_define_function(rx, def_node),

			LogicalPlan::Return(ret_node) => self.compile_return(rx, ret_node),

			LogicalPlan::CallFunction(call_node) => self.compile_call_function(call_node),

			LogicalPlan::DefineClosure(closure_node) => self.compile_define_closure(rx, closure_node),

			LogicalPlan::Scalar(scalar) => self.compile_scalar(scalar),

			LogicalPlan::CreateIndex(_) => return_error!(index_not_supported()),

			_ => unimplemented!(),
		}
	}

	#[inline(never)]
	fn compile_run_tests(
		&mut self,
		rx: &mut Transaction<'_>,
		scope: logical::create::node::RunTestsNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		match scope {
			logical::create::node::RunTestsNode::All => {
				return Ok(PhysicalPlan::RunTests(nodes::RunTestsNode {
					scope: nodes::RunTestsScope::All,
				}));
			}
			logical::create::node::RunTestsNode::Namespace(ns) => {
				let ns_segments: Vec<&str> = ns.segments.iter().map(|n| n.text()).collect();
				let namespace_name = ns_segments.join("::");
				let Some(namespace_def) = self.catalog.find_namespace_by_segments(rx, &ns_segments)?
				else {
					let ns_fragment = if let Some(n) = ns.segments.first() {
						let interned = self.interner.intern_fragment(n);
						interned.with_text(&namespace_name)
					} else {
						Fragment::internal("default")
					};
					return_error!(namespace_not_found(ns_fragment, &namespace_name));
				};
				let namespace_id = if let Some(n) = ns.segments.first() {
					let interned = self.interner.intern_fragment(n);
					interned.with_text(&namespace_name)
				} else {
					Fragment::internal(namespace_name)
				};
				let resolved_namespace = ResolvedNamespace::new(namespace_id, namespace_def);
				return Ok(PhysicalPlan::RunTests(nodes::RunTestsNode {
					scope: nodes::RunTestsScope::Namespace(resolved_namespace),
				}));
			}
			logical::create::node::RunTestsNode::Single(test) => {
				let ns_segments: Vec<&str> = test.namespace.iter().map(|n| n.text()).collect();
				let namespace_name = if ns_segments.is_empty() {
					"default".to_string()
				} else {
					ns_segments.join("::")
				};
				let Some(namespace_def) = self.catalog.find_namespace_by_segments(rx, &ns_segments)?
				else {
					let ns_fragment = if let Some(n) = test.namespace.first() {
						let interned = self.interner.intern_fragment(n);
						interned.with_text(&namespace_name)
					} else {
						Fragment::internal("default")
					};
					return_error!(namespace_not_found(ns_fragment, &namespace_name));
				};
				let namespace_id = if let Some(n) = test.namespace.first() {
					let interned = self.interner.intern_fragment(n);
					interned.with_text(&namespace_name)
				} else {
					Fragment::internal(namespace_name)
				};
				let resolved_namespace = ResolvedNamespace::new(namespace_id, namespace_def);
				return Ok(PhysicalPlan::RunTests(nodes::RunTestsNode {
					scope: nodes::RunTestsScope::Single(
						resolved_namespace,
						self.interner.intern_fragment(&test.name).text().to_string(),
					),
				}));
			}
		}
	}

	#[inline(never)]
	fn compile_create_migration(
		&mut self,
		create: logical::create::node::CreateMigrationNode,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		return Ok(PhysicalPlan::CreateMigration(nodes::create::CreateMigrationNode {
			name: create.name,
			body_source: create.body_source,
			rollback_body_source: create.rollback_body_source,
		}));
	}

	#[inline(never)]
	fn compile_alter_remote_namespace(
		&mut self,
		alter: logical::alter::remote_namespace::AlterRemoteNamespaceNode<'bump>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_name: String = alter.namespace.iter().map(|s| s.text()).collect::<Vec<_>>().join("::");
		let namespace = Fragment::internal(ns_name);
		return Ok(PhysicalPlan::AlterRemoteNamespace(nodes::create::AlterRemoteNamespaceNode {
			namespace,
			grpc: self.interner.intern_fragment(&alter.grpc),
		}));
	}
}
