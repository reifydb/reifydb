// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_plan::logical::{
	LogicalPlan,
	drop::{
		DropBindingNode, DropDictionaryNode, DropDurableSubscriptionNode, DropHandlerNode, DropNamespaceNode,
		DropPrimaryKeyNode, DropProcedureNode, DropQueueNode, DropRelationshipNode, DropRingBufferNode,
		DropSeriesNode, DropSinkNode, DropSourceNode, DropSumTypeNode, DropTableNode, DropTestNode,
		DropViewNode, DropWindowedViewGroupNode,
	},
	security::{DropAuthenticationNode, DropIdentityAttributeNode, DropIdentityNode, DropPolicyNode, DropRoleNode},
};
use reifydb_rql_syntax::ast::ast::drop::AstDrop;
use reifydb_value::error::ValueError;

use crate::plan::logical::Compiler;

impl Compiler {
	pub(crate) fn compile_drop(&self, ast: AstDrop) -> Result<LogicalPlan, ValueError> {
		match ast {
			AstDrop::Namespace(node) => Ok(LogicalPlan::DropNamespace(DropNamespaceNode {
				segments: node.namespace.segments.into_iter().map(|f| f.to_owned()).collect(),
				if_exists: node.if_exists,
				cascade: node.cascade,
			})),
			AstDrop::Table(node) => Ok(LogicalPlan::DropTable(DropTableNode {
				table: node.table,
				if_exists: node.if_exists,
				cascade: node.cascade,
			})),
			AstDrop::View(node) => Ok(LogicalPlan::DropView(DropViewNode {
				view: node.view,
				if_exists: node.if_exists,
				cascade: node.cascade,
			})),
			AstDrop::RingBuffer(node) => Ok(LogicalPlan::DropRingBuffer(DropRingBufferNode {
				ringbuffer: node.ringbuffer,
				if_exists: node.if_exists,
				cascade: node.cascade,
			})),
			AstDrop::Queue(node) => Ok(LogicalPlan::DropQueue(DropQueueNode {
				queue: node.queue,
				if_exists: node.if_exists,
				cascade: node.cascade,
			})),
			AstDrop::Dictionary(node) => Ok(LogicalPlan::DropDictionary(DropDictionaryNode {
				dictionary: node.dictionary,
				if_exists: node.if_exists,
				cascade: node.cascade,
			})),
			AstDrop::Enum(node) => Ok(LogicalPlan::DropSumType(DropSumTypeNode {
				sumtype: node.sumtype,
				if_exists: node.if_exists,
				cascade: node.cascade,
			})),
			AstDrop::Series(node) => Ok(LogicalPlan::DropSeries(DropSeriesNode {
				series: node.series,
				if_exists: node.if_exists,
				cascade: node.cascade,
			})),
			AstDrop::Identity(node) => Ok(LogicalPlan::DropIdentity(DropIdentityNode {
				name: node.name.to_owned(),
				kind: node.kind,
				if_exists: node.if_exists,
			})),
			AstDrop::IdentityAttribute(node) => {
				Ok(LogicalPlan::DropIdentityAttribute(DropIdentityAttributeNode {
					name: node.name.to_owned(),
					if_exists: node.if_exists,
				}))
			}
			AstDrop::Role(node) => Ok(LogicalPlan::DropRole(DropRoleNode {
				name: node.name.to_owned(),
				if_exists: node.if_exists,
			})),
			AstDrop::Authentication(node) => Ok(LogicalPlan::DropAuthentication(DropAuthenticationNode {
				user: node.user.to_owned(),
				if_exists: node.if_exists,
				method: node.method.to_owned(),
			})),
			AstDrop::AuthenticationMethod(node) => self.compile_drop_authentication_method(node),
			AstDrop::Policy(node) => Ok(LogicalPlan::DropPolicy(DropPolicyNode {
				target_type: node.target_type,
				name: node.name.to_owned(),
				if_exists: node.if_exists,
			})),
			AstDrop::Source(node) => Ok(LogicalPlan::DropSource(DropSourceNode {
				source: node.source,
				if_exists: node.if_exists,
				cascade: node.cascade,
			})),
			AstDrop::WindowedViewGroup(node) => {
				Ok(LogicalPlan::DropWindowedViewGroup(DropWindowedViewGroupNode {
					group: node.group,
					if_exists: node.if_exists,
				}))
			}
			AstDrop::DurableSubscription(node) => {
				Ok(LogicalPlan::DropDurableSubscription(DropDurableSubscriptionNode {
					subscription: node.subscription,
					if_exists: node.if_exists,
				}))
			}
			AstDrop::Sink(node) => Ok(LogicalPlan::DropSink(DropSinkNode {
				sink: node.sink,
				if_exists: node.if_exists,
				cascade: node.cascade,
			})),
			AstDrop::Procedure(node) => Ok(LogicalPlan::DropProcedure(DropProcedureNode {
				procedure: node.procedure,
				if_exists: node.if_exists,
			})),
			AstDrop::Handler(node) => Ok(LogicalPlan::DropHandler(DropHandlerNode {
				handler: node.handler,
				if_exists: node.if_exists,
			})),
			AstDrop::Test(node) => Ok(LogicalPlan::DropTest(DropTestNode {
				test: node.test,
				if_exists: node.if_exists,
			})),
			AstDrop::Binding(node) => Ok(LogicalPlan::DropBinding(DropBindingNode {
				binding: node.binding,
				if_exists: node.if_exists,
			})),
			AstDrop::Relationship(node) => Ok(LogicalPlan::DropRelationship(DropRelationshipNode {
				name: node.name.to_owned(),
				source: node.source,
				if_exists: node.if_exists,
			})),
			AstDrop::PrimaryKey(node) => Ok(LogicalPlan::DropPrimaryKey(DropPrimaryKeyNode {
				table: node.table,
				if_exists: node.if_exists,
			})),
		}
	}
}
