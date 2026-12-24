// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Display, ops::Bound};

use reifydb_model::{
	common::JoinType,
	interface::{catalog::partition::PartitionColumn, resolved::object::ResolvedObject},
};
use reifydb_rql_compiler::plan::physical::{
	AggregateNode, AppendPhysicalNode, ApplyNode, AssertNode, DistinctNode, ExtendNode, FilterNode, GateNode,
	JoinInnerNode, JoinLeftNode, JoinNaturalNode, LookupNode, MapNode, PatchNode, PhysicalPlan, SortNode, TakeNode,
};
use reifydb_rql_plan::nodes::{
	PartitionKey, RowKey, RowKeyPredicate, ScalarNode, SeriesBound, create::AlterSequenceNode,
};
use reifydb_rql_syntax::print::printer::print;

use crate::procedure::rql::explain::series_scan::series_scan_detail;

pub(crate) fn describe(plan: &PhysicalPlan) -> (&'static str, String) {
	match plan {
		PhysicalPlan::Loop(_) => ("Loop", String::new()),
		PhysicalPlan::While(_) => ("While", String::new()),
		PhysicalPlan::For(_) => ("For", String::new()),
		PhysicalPlan::Break => ("Break", String::new()),
		PhysicalPlan::Continue => ("Continue", String::new()),
		PhysicalPlan::CreateDeferredView(_) => ("CreateDeferredView", String::new()),
		PhysicalPlan::CreateDeferredWindowedViewGroup(_) => ("CreateDeferredWindowedViewGroup", String::new()),
		PhysicalPlan::CreateDurableSubscription(_) => ("CreateDurableSubscription", String::new()),
		PhysicalPlan::CreateTransactionalView(_) => ("CreateTransactionalView", String::new()),
		PhysicalPlan::CreateNamespace(_) => ("CreateNamespace", String::new()),
		PhysicalPlan::CreateRemoteNamespace(_) => ("CreateRemoteNamespace", String::new()),
		PhysicalPlan::CreateTable(_) => ("CreateTable", String::new()),
		PhysicalPlan::CreateRingBuffer(_) => ("CreateRingBuffer", String::new()),
		PhysicalPlan::CreateQueue(_) => ("CreateQueue", String::new()),
		PhysicalPlan::CreateDictionary(_) => ("CreateDictionary", String::new()),
		PhysicalPlan::CreateSumType(_) => ("CreateSumType", String::new()),
		PhysicalPlan::DropNamespace(_) => ("DropNamespace", String::new()),
		PhysicalPlan::DropTable(_) => ("DropTable", String::new()),
		PhysicalPlan::DropView(_) => ("DropView", String::new()),
		PhysicalPlan::DropRingBuffer(_) => ("DropRingBuffer", String::new()),
		PhysicalPlan::DropQueue(_) => ("DropQueue", String::new()),
		PhysicalPlan::DropDictionary(_) => ("DropDictionary", String::new()),
		PhysicalPlan::DropSumType(_) => ("DropSumType", String::new()),
		PhysicalPlan::DropSeries(_) => ("DropSeries", String::new()),
		PhysicalPlan::DropProcedure(_) => ("DropProcedure", String::new()),
		PhysicalPlan::DropHandler(_) => ("DropHandler", String::new()),
		PhysicalPlan::DropTest(_) => ("DropTest", String::new()),
		PhysicalPlan::CreateSource(_) => ("CreateSource", String::new()),
		PhysicalPlan::CreateSink(_) => ("CreateSink", String::new()),
		PhysicalPlan::CreateBinding(_) => ("CreateBinding", String::new()),
		PhysicalPlan::CreateRelationship(_) => ("CreateRelationship", String::new()),
		PhysicalPlan::DropSource(_) => ("DropSource", String::new()),
		PhysicalPlan::DropSink(_) => ("DropSink", String::new()),
		PhysicalPlan::DropWindowedViewGroup(_) => ("DropWindowedViewGroup", String::new()),
		PhysicalPlan::DropDurableSubscription(_) => ("DropDurableSubscription", String::new()),
		PhysicalPlan::DropBinding(_) => ("DropBinding", String::new()),
		PhysicalPlan::DropRelationship(_) => ("DropRelationship", String::new()),
		PhysicalPlan::CreateIdentity(n) => ("CreateIdentity", format!("name={}", n.name.text())),
		PhysicalPlan::AlterIdentity(n) => ("AlterIdentity", format!("name={}", n.name.text())),
		PhysicalPlan::CreateIdentityAttribute(n) => {
			("CreateIdentityAttribute", format!("name={}", n.name.text()))
		}
		PhysicalPlan::CreateRole(n) => ("CreateRole", format!("name={}", n.name.text())),
		PhysicalPlan::Grant(n) => ("Grant", format!("role={} user={}", n.role.text(), n.user.text())),
		PhysicalPlan::Revoke(n) => ("Revoke", format!("role={} user={}", n.role.text(), n.user.text())),
		PhysicalPlan::DropIdentity(n) => {
			("DropIdentity", format!("name={} if_exists={}", n.name.text(), n.if_exists))
		}
		PhysicalPlan::DropIdentityAttribute(n) => {
			("DropIdentityAttribute", format!("name={} if_exists={}", n.name.text(), n.if_exists))
		}
		PhysicalPlan::DropRole(n) => ("DropRole", format!("name={} if_exists={}", n.name.text(), n.if_exists)),
		PhysicalPlan::CreateAuthentication(n) => {
			("CreateAuthentication", format!("user={} method={}", n.user.text(), n.method.text()))
		}
		PhysicalPlan::DropAuthentication(n) => (
			"DropAuthentication",
			format!("user={} method={} if_exists={}", n.user.text(), n.method.text(), n.if_exists),
		),
		PhysicalPlan::CreatePolicy(n) => {
			let name = n.name.as_ref().map(|f| f.text()).unwrap_or("<unnamed>");
			("CreatePolicy", format!("name={} type={}", name, n.target_type))
		}
		PhysicalPlan::AlterPolicy(n) => ("AlterPolicy", format!("name={} enabled={}", n.name.text(), n.enable)),
		PhysicalPlan::DropPolicy(n) => {
			("DropPolicy", format!("name={} if_exists={}", n.name.text(), n.if_exists))
		}
		PhysicalPlan::CreateAuthenticationMethod(n) => {
			("CreateAuthenticationMethod", format!("name={}", n.name.text()))
		}
		PhysicalPlan::AlterAuthenticationMethod(n) => {
			("AlterAuthenticationMethod", format!("name={}", n.name.text()))
		}
		PhysicalPlan::DropAuthenticationMethod(n) => {
			("DropAuthenticationMethod", format!("name={} if_exists={}", n.name.text(), n.if_exists))
		}
		PhysicalPlan::AlterSequence(AlterSequenceNode {
			sequence,
			column,
			value,
		}) => ("AlterSequence", format!("{}.{} = {}", sequence.def().name, column.name(), value)),
		PhysicalPlan::Delete(_) => ("Delete", String::new()),
		PhysicalPlan::DeleteRingBuffer(_) => ("DeleteRingBuffer", String::new()),
		PhysicalPlan::InsertTable(_) => ("InsertTable", String::new()),
		PhysicalPlan::InsertRingBuffer(_) => ("InsertRingBuffer", String::new()),
		PhysicalPlan::InsertQueue(_) => ("InsertQueue", String::new()),
		PhysicalPlan::InsertDictionary(_) => ("InsertDictionary", String::new()),
		PhysicalPlan::DeleteSeries(_) => ("DeleteSeries", String::new()),
		PhysicalPlan::InsertSeries(_) => ("InsertSeries", String::new()),
		PhysicalPlan::Update(_) => ("Update", String::new()),
		PhysicalPlan::UpdateRingBuffer(_) => ("UpdateRingBuffer", String::new()),
		PhysicalPlan::UpdateSeries(_) => ("UpdateSeries", String::new()),
		PhysicalPlan::Aggregate(AggregateNode {
			by,
			map,
			..
		}) => {
			let by_str = by.iter().map(|e| e.to_string()).collect::<Vec<_>>().join(", ");
			let map_str = map.iter().map(|e| e.to_string()).collect::<Vec<_>>().join(", ");
			("Aggregate", format!("by=[{}] map=[{}]", by_str, map_str))
		}
		PhysicalPlan::Filter(FilterNode {
			conditions,
			..
		}) => ("Filter", expressions_inline(conditions)),
		PhysicalPlan::Gate(GateNode {
			conditions,
			..
		}) => ("Gate", expressions_inline(conditions)),
		PhysicalPlan::Assert(AssertNode {
			conditions,
			message,
			..
		}) => {
			let cond = expressions_inline(conditions);
			match message {
				Some(msg) => ("Assert", format!("\"{}\" [{}]", msg, cond)),
				None => ("Assert", format!("[{}]", cond)),
			}
		}
		PhysicalPlan::AssertBlock(node) => {
			let kind = if node.expect_error {
				"AssertError"
			} else {
				"AssertBlock"
			};
			let msg = node.message.as_deref().unwrap_or("");
			(kind, format!("\"{}\"", msg))
		}
		PhysicalPlan::Take(TakeNode {
			take,
			..
		}) => ("Take", take.to_string()),
		PhysicalPlan::Sort(SortNode {
			by,
			..
		}) => ("Sort", expressions_inline(by)),
		PhysicalPlan::Map(MapNode {
			map,
			..
		}) => ("Map", expressions_inline(map)),
		PhysicalPlan::Extend(ExtendNode {
			extend,
			..
		}) => ("Extend", expressions_inline(extend)),
		PhysicalPlan::Patch(PatchNode {
			assignments,
			..
		}) => ("Patch", expressions_inline(assignments)),
		PhysicalPlan::JoinInner(JoinInnerNode {
			on,
			..
		}) => ("JoinInner", format!("on=[{}]", expressions_inline(on))),
		PhysicalPlan::JoinLeft(JoinLeftNode {
			on,
			..
		}) => ("JoinLeft", format!("on=[{}]", expressions_inline(on))),
		PhysicalPlan::JoinNatural(JoinNaturalNode {
			join_type,
			..
		}) => {
			let kind = match join_type {
				JoinType::Inner => "Inner",
				JoinType::Left => "Left",
			};
			("JoinNatural", format!("type={}", kind))
		}
		PhysicalPlan::Lookup(LookupNode {
			join_type,
			on,
			..
		}) => {
			let kind = match join_type {
				JoinType::Inner => "Inner",
				JoinType::Left => "Left",
			};
			("Lookup", format!("type={} on=[{}]", kind, expressions_inline(on)))
		}
		PhysicalPlan::IndexScan(node) => (
			"IndexScan",
			format!("{}::{}::{}", node.source.namespace().name(), node.source.name(), node.index_name),
		),
		PhysicalPlan::TableScan(node) => {
			("TableScan", format!("{}::{}", node.source.namespace().name(), node.source.name()))
		}
		PhysicalPlan::ViewScan(node) => {
			("ViewScan", format!("{}::{}", node.source.namespace().name(), node.source.name()))
		}
		PhysicalPlan::RingBufferScan(node) => {
			("RingBufferScan", format!("{}::{}", node.source.namespace().name(), node.source.name()))
		}
		PhysicalPlan::DictionaryScan(node) => {
			("DictionaryScan", format!("{}::{}", node.source.namespace().name(), node.source.name()))
		}
		PhysicalPlan::SeriesScan(node) => ("SeriesScan", series_scan_detail(node)),
		PhysicalPlan::QueueScan(node) => {
			("QueueScan", format!("{}::{}", node.source.namespace().name(), node.source.name()))
		}
		PhysicalPlan::Apply(ApplyNode {
			operator,
			params,
			..
		}) => {
			let summary = if params.is_empty() {
				"no args".to_string()
			} else {
				format!("{} args", params.len())
			};
			("Apply", format!("operator={} {}", operator.text(), summary))
		}
		PhysicalPlan::RemoteScan(node) => (
			"RemoteScan",
			format!(
				"{}::{} @ {} rql=\"{}\"",
				node.local_namespace,
				node.remote_name,
				node.address,
				print(&node.query).expect("pushed steps are print-checked")
			),
		),
		PhysicalPlan::InlineData(node) => {
			let total_fields: usize = node.rows.iter().map(|row| row.len()).sum();
			("InlineData", format!("rows={} fields={}", node.rows.len(), total_fields))
		}
		PhysicalPlan::Distinct(DistinctNode {
			columns,
			..
		}) => {
			let detail = if columns.is_empty() {
				"primary key".to_string()
			} else {
				columns.iter().map(|c| c.name().to_string()).collect::<Vec<_>>().join(", ")
			};
			("Distinct", detail)
		}
		PhysicalPlan::Changes(node) => ("Changes", format!("{:?}", node.with)),
		PhysicalPlan::CreatePrimaryKey(_) => ("CreatePrimaryKey", String::new()),
		PhysicalPlan::CreateColumnProperty(_) => ("CreateColumnProperty", String::new()),
		PhysicalPlan::CreateProcedure(_) => ("CreateProcedure", String::new()),
		PhysicalPlan::CreateSeries(_) => ("CreateSeries", String::new()),
		PhysicalPlan::CreateEvent(_) => ("CreateEvent", String::new()),
		PhysicalPlan::CreateTest(_) => ("CreateTest", String::new()),
		PhysicalPlan::RunTests(_) => ("RunTests", String::new()),
		PhysicalPlan::CreateMigration(_) => ("CreateMigration", String::new()),
		PhysicalPlan::Migrate(_) => ("Migrate", String::new()),
		PhysicalPlan::RollbackMigration(_) => ("RollbackMigration", String::new()),
		PhysicalPlan::Dispatch(_) => ("Dispatch", String::new()),
		PhysicalPlan::AlterTable(node) => {
			("AlterTable", format!("{}.{}", node.namespace.name(), node.table.text()))
		}
		PhysicalPlan::AlterRemoteNamespace(_) => ("AlterRemoteNamespace", String::new()),
		PhysicalPlan::TableVirtualScan(node) => {
			("TableVirtualScan", format!("{}::{}", node.source.namespace().name(), node.source.name()))
		}
		PhysicalPlan::Generator(node) => ("Generator", node.name.text().to_string()),
		PhysicalPlan::Window(node) => ("Window", node.with.windows.describe()),
		PhysicalPlan::Declare(node) => ("Declare", format!("{} = {}", node.name.text(), node.value)),
		PhysicalPlan::Assign(node) => ("Assign", format!("{} = {}", node.name.text(), node.value)),
		PhysicalPlan::Variable(node) => ("Variable", node.variable_expr.fragment.text().to_string()),
		PhysicalPlan::ReturningScan(node) => ("ReturningScan", format!("{:?}", node.half)),
		PhysicalPlan::Returning(node) => ("Returning", format!("pre={}", node.pre.is_some())),
		PhysicalPlan::Scalar(ScalarNode::Expression(alias)) => {
			("Map", format!("{} as {}", alias.expression, alias.alias))
		}
		PhysicalPlan::Scalar(ScalarNode::Variable(node)) => {
			("Variable", node.variable_expr.fragment.text().to_string())
		}
		PhysicalPlan::Conditional(node) => ("Conditional", format!("if {}", node.condition)),
		PhysicalPlan::Environment(_) => ("Environment", String::new()),
		PhysicalPlan::RowPointLookup(lookup) => {
			let source_name = source_name_of(&lookup.source);
			("RowPointLookup", format!("source={} row={}", source_name, lookup.row_number))
		}
		PhysicalPlan::RowListLookup(lookup) => {
			let source_name = source_name_of(&lookup.source);
			let rows = lookup.row_numbers.iter().map(|n| n.to_string()).collect::<Vec<_>>().join(", ");
			("RowListLookup", format!("source={} rows=[{}]", source_name, rows))
		}
		PhysicalPlan::RowRangeScan(scan) => {
			let source_name = source_name_of(&scan.source);
			("RowRangeScan", format!("source={} range={}..={}", source_name, scan.start, scan.end))
		}
		PhysicalPlan::RowParameterLookup(lookup) => {
			let source_name = source_name_of(&lookup.source);
			let keys = match &lookup.predicate {
				RowKeyPredicate::Point(key) => format!("key={}", row_key_text(key)),
				RowKeyPredicate::List(keys) => {
					let keys = keys.iter().map(row_key_text).collect::<Vec<_>>().join(", ");
					format!("keys=[{}]", keys)
				}
				RowKeyPredicate::Range {
					start,
					end,
				} => format!("range={}..={}", row_key_text(start), row_key_text(end)),
			};
			("RowParameterLookup", format!("source={} {}", source_name, keys))
		}
		PhysicalPlan::PartitionParameterScan(node) => {
			let (source_name, columns) = match &*node.scan {
				PhysicalPlan::TableScan(scan) => {
					(scan.source.name().to_string(), scan.source.def().partition_by.clone())
				}
				PhysicalPlan::ViewScan(scan) => {
					(scan.source.name().to_string(), scan.source.def().partition_by().to_vec())
				}
				PhysicalPlan::RingBufferScan(scan) => {
					(scan.source.name().to_string(), scan.source.def().partition_by.clone())
				}
				_ => (String::new(), Vec::new()),
			};
			let keys = partition_keys_text(&columns, &node.keys);
			("PartitionParameterScan", format!("source={} keys={}", source_name, keys))
		}
		PhysicalPlan::SeriesParameterScan(node) => {
			let (source_name, columns) = match &*node.scan {
				PhysicalPlan::SeriesScan(scan) => {
					(scan.source.name().to_string(), scan.source.def().partition_by.clone())
				}
				_ => (String::new(), Vec::new()),
			};
			let mut parts = vec![format!("source={}", source_name)];
			if !node.starts.is_empty() {
				let starts = node.starts.iter().map(series_bound_text).collect::<Vec<_>>().join(", ");
				parts.push(format!("start=[{}]", starts));
			}
			if !node.ends.is_empty() {
				let ends = node.ends.iter().map(series_bound_text).collect::<Vec<_>>().join(", ");
				parts.push(format!("end=[{}]", ends));
			}
			if let Some(keys) = &node.partition_keys {
				parts.push(format!("partition={}", partition_keys_text(&columns, keys)));
			}
			("SeriesParameterScan", parts.join(" "))
		}
		PhysicalPlan::DefineFunction(def) => {
			let params: Vec<String> = def
				.parameters
				.iter()
				.map(|p| {
					if let Some(ref tc) = p.type_constraint {
						format!("${}: {:?}", p.name.text(), tc)
					} else {
						format!("${}", p.name.text())
					}
				})
				.collect();
			let ret = if let Some(ref rt) = def.return_type {
				format!(" -> {:?}", rt)
			} else {
				String::new()
			};
			("DefineFunction", format!("{}[{}]{}", def.name.text(), params.join(", "), ret))
		}
		PhysicalPlan::Return(ret) => {
			let value = ret.value.as_ref().map(|expr| expr.to_string()).unwrap_or_default();
			("Return", value)
		}
		PhysicalPlan::CallFunction(call) => {
			let args: Vec<String> = call.arguments.iter().map(|a| format!("{}", a)).collect();
			("CallFunction", format!("{}({})", call.name.text(), args.join(", ")))
		}
		PhysicalPlan::Append(node) => match node {
			AppendPhysicalNode::IntoVariable {
				target,
				..
			} => ("Append", format!("${}", target.text())),
			AppendPhysicalNode::Query {
				..
			} => ("Append", String::new()),
		},
		PhysicalPlan::DefineClosure(node) => {
			let params: Vec<String> = node
				.parameters
				.iter()
				.map(|p| {
					if let Some(ref tc) = p.type_constraint {
						format!("${}: {:?}", p.name.text(), tc)
					} else {
						format!("${}", p.name.text())
					}
				})
				.collect();
			("DefineClosure", format!("[{}]", params.join(", ")))
		}
	}
}

fn series_bound_text(bound: &SeriesBound) -> String {
	match bound {
		SeriesBound::Constant(value) => value.to_string(),
		SeriesBound::Variable(variable) => variable.fragment.text().to_string(),
	}
}

fn partition_keys_text(columns: &[PartitionColumn], keys: &[PartitionKey]) -> String {
	let (marker, keys) = match keys {
		[PartitionKey::Prefix(prefix)] => ("prefix", prefix.as_slice()),
		keys => ("", keys),
	};
	let named = columns
		.iter()
		.zip(keys)
		.map(|(column, key)| format!("{}={}", column.name, partition_key_text(key)))
		.collect::<Vec<_>>()
		.join(", ");
	format!("{}[{}]", marker, named)
}

fn partition_key_text(key: &PartitionKey) -> String {
	match key {
		PartitionKey::Constant(value) => value.to_string(),
		PartitionKey::Variable {
			variable,
			..
		} => variable.fragment.text().to_string(),
		PartitionKey::In(items) => {
			format!("in [{}]", items.iter().map(partition_key_text).collect::<Vec<_>>().join(", "))
		}
		PartitionKey::InList {
			variable,
			..
		} => format!("in {}", variable.fragment.text()),
		PartitionKey::Dictionary {
			key,
			..
		} => format!("dictionary({})", partition_key_text(key)),
		PartitionKey::Range {
			start,
			end,
		} => {
			let edges = [bound_text(start, ">=", ">"), bound_text(end, "<=", "<")];
			format!("range({})", edges.into_iter().flatten().collect::<Vec<_>>().join(", "))
		}
		PartitionKey::Prefix(keys) => {
			format!("prefix[{}]", keys.iter().map(partition_key_text).collect::<Vec<_>>().join(", "))
		}
	}
}

fn bound_text(bound: &Bound<Box<PartitionKey>>, included: &str, excluded: &str) -> Option<String> {
	match bound {
		Bound::Included(key) => Some(format!("{} {}", included, partition_key_text(key))),
		Bound::Excluded(key) => Some(format!("{} {}", excluded, partition_key_text(key))),
		Bound::Unbounded => None,
	}
}

fn row_key_text(key: &RowKey) -> String {
	match key {
		RowKey::Constant(row_number) => row_number.to_string(),
		RowKey::Variable(variable) => variable.fragment.text().to_string(),
	}
}

fn source_name_of(source: &ResolvedObject) -> String {
	match source {
		ResolvedObject::Table(t) => t.identifier().text().to_string(),
		ResolvedObject::View(v) => v.identifier().text().to_string(),
		ResolvedObject::RingBuffer(rb) => rb.identifier().text().to_string(),
		_ => "unknown".to_string(),
	}
}

fn expressions_inline<E: Display>(items: &[E]) -> String {
	items.iter().map(|e| e.to_string()).collect::<Vec<_>>().join(", ")
}
