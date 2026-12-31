// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	sync::Arc,
};

use reifydb_rql_syntax::ast::{
	ast::{Ast, create::AstCreate},
	parse,
};

use crate::{
	describe::{
		Statement,
		error::{DescribeError, DescribeFault},
		model::{
			Column, ColumnValue, Computed, Content, Immutable, Object, OperationKind, Policy, Project,
			Step, Storage, StorageKind, Window, WindowKind, Written, WrittenDurability,
		},
		name::{ParentNamespace, quoted_name},
	},
	document::position::Pos,
};

type IsExpected = fn(&AstCreate) -> bool;

type Objects<'a> = HashMap<&'a str, &'a Object>;

pub(crate) fn render_project(project: &Project, parent: &ParentNamespace) -> Result<Vec<Statement>, DescribeError> {
	let objects = project.objects.iter().map(|object| (object.type_name.as_str(), object)).collect::<Objects>();
	let mut statements = render_namespaces(project, parent)?;
	for object in &project.objects {
		statements.push(render_object(object, &objects)?);
	}
	for policy in &project.policies {
		for on_type in &policy.on_types {
			statements.push(render_policy(policy, objects[on_type.as_str()], parent)?);
		}
	}
	Ok(statements)
}

fn render_namespaces(project: &Project, parent: &ParentNamespace) -> Result<Vec<Statement>, DescribeError> {
	let Some(first) = project.objects.iter().map(|object| object.pos).min() else {
		return Ok(Vec::new());
	};
	let used = project
		.objects
		.iter()
		.map(|object| (object.path.namespace_rql(), object.path.namespace_plain(), object.pos));
	let mut seen = HashSet::new();
	let mut statements = Vec::new();
	for (rql, plain, pos) in [(parent.rql(), parent.plain(), first)].into_iter().chain(used) {
		if !seen.insert(rql.clone()) {
			continue;
		}
		let rql = format!("create namespace if not exists {rql}");
		statements.push(checked(rql, pos, plain, |create| matches!(create, AstCreate::Namespace(_)))?);
	}
	Ok(statements)
}

fn render_object(object: &Object, objects: &Objects<'_>) -> Result<Statement, DescribeError> {
	let (rql, is_expected) = match &object.content {
		Content::Written(written) => render_written(object, written),
		Content::Computed(computed) => {
			let source = objects[computed.source_type.as_str()];
			(render_computed(object, computed, source), is_view as IsExpected)
		}
	};
	checked(rql, object.pos, object.path.plain(), is_expected)
}

fn is_view(create: &AstCreate) -> bool {
	matches!(create, AstCreate::DeferredView(_))
}

fn render_written(object: &Object, written: &Written) -> (String, IsExpected) {
	let (keyword, is_expected): (_, IsExpected) = match object.storage.kind {
		StorageKind::Table => ("table", |create| matches!(create, AstCreate::Table(_))),
		StorageKind::Series {
			..
		} => ("series", |create| matches!(create, AstCreate::Series(_))),
		StorageKind::RingBuffer {
			..
		} => ("ringbuffer", |create| matches!(create, AstCreate::RingBuffer(_))),
	};
	let mut settings = object.storage.placement();
	settings.extend(written.time.as_ref().map(|column| format!("time: event({})", quoted_name(column))));
	if written.durability == WrittenDurability::Volatile {
		settings.push("durability: volatile".to_string());
	}
	settings.extend(object.storage.row());
	let columns = braced(written.columns.iter().map(render_column));
	let rql = format!("create {keyword} {} {columns}{}", object.path.object_rql(), with(settings));
	(rql, is_expected)
}

fn render_computed(object: &Object, computed: &Computed, source: &Object) -> String {
	let keyword = match object.storage.kind {
		StorageKind::Table => "",
		StorageKind::Series {
			..
		} => "series ",
		StorageKind::RingBuffer {
			..
		} => "ringbuffer ",
	};
	let settings = object.storage.placement().into_iter().chain(object.storage.row()).collect();
	let columns = braced(computed.columns.iter().map(|computed| render_column(&computed.column)));
	format!(
		"create deferred {keyword}view {} {columns}{} as {{ from {} {} }}",
		object.path.object_rql(),
		with(settings),
		source.path.object_rql(),
		render_steps(computed)
	)
}

fn render_steps(computed: &Computed) -> String {
	let named = |column: &Column| quoted_name(&column.name);
	let calculated = computed.columns.iter().filter_map(|computed| match &computed.value {
		ColumnValue::SameName => None,
		ColumnValue::Expression(rql) => Some(format!("{}: {}", named(&computed.column), rql.rql())),
	});
	let step = match computed.steps.first() {
		None => {
			return format!(
				"map {}",
				braced(computed.columns.iter().map(|computed| match &computed.value {
					ColumnValue::SameName => named(&computed.column),
					ColumnValue::Expression(rql) => {
						format!("{}: {}", named(&computed.column), rql.rql())
					}
				}))
			);
		}
		Some(Step::Window(window)) => render_window(window, braced(calculated)),
		Some(Step::Aggregate {
			by,
		}) => render_aggregate(by, braced(calculated)),
	};
	let map = braced(computed.columns.iter().map(|computed| named(&computed.column)));
	format!("{step} map {map}")
}

fn render_aggregate(by: &[String], calculated: String) -> String {
	let by = match by.is_empty() {
		true => String::new(),
		false => format!(" by {}", braced(by.iter().map(|column| quoted_name(column)))),
	};
	format!("aggregate {calculated}{by}")
}

fn render_window(window: &Window, calculated: String) -> String {
	let (kind, mut settings) = match &window.kind {
		WindowKind::Tumbling {
			duration,
		} => ("tumbling", vec![format!("duration: {}", duration.as_str())]),
		WindowKind::Sliding {
			duration,
			slide,
		} => ("sliding", vec![format!("duration: {}", duration.as_str()), format!("slide: {}", slide.as_str())]),
		WindowKind::Rolling {
			duration,
			pane,
			lag,
		} => {
			let mut settings = vec![format!("duration: {}", duration.as_str())];
			settings.extend(pane.as_ref().map(|pane| format!("pane: {}", pane.as_str())));
			settings.extend(lag.as_ref().map(|lag| format!("lag: {}", lag.as_str())));
			("rolling", settings)
		}
		WindowKind::Session {
			gap,
		} => ("session", vec![format!("gap: {}", gap.as_str())]),
	};
	settings.extend(window.drop.as_ref().map(|drop| format!("drop: {}", drop.as_str())));
	settings.extend(window.immutable.as_ref().map(|immutable| match immutable {
		Immutable::Always => "immutable: true".to_string(),
		Immutable::Never => "immutable: false".to_string(),
		Immutable::After(span) => format!("immutable: {}", span.as_str()),
	}));
	let by = match window.by.is_empty() {
		true => String::new(),
		false => format!(" by {}", braced(window.by.iter().map(|column| quoted_name(column)))),
	};
	format!("window {kind} {calculated}{}{by}", with(settings))
}

fn render_policy(policy: &Policy, object: &Object, parent: &ParentNamespace) -> Result<Statement, DescribeError> {
	let target = match (&object.content, &object.storage.kind) {
		(Content::Computed(_), _) => "view",
		(Content::Written(_), StorageKind::Table) => "table",
		(
			Content::Written(_),
			StorageKind::Series {
				..
			},
		) => "series",
		(
			Content::Written(_),
			StorageKind::RingBuffer {
				..
			},
		) => "ringbuffer",
	};
	let name = [parent.plain(), policy.name.clone(), object.path.plain_below(parent)].join("::");
	let operations = braced(policy.operations.iter().map(|operation| {
		format!("{}: {{ filter {{ {} }} }}", operation.kind.word(), operation.condition.rql())
	}));
	let rql = format!("create {target} policy {} on {} {operations}", quoted_name(&name), object.path.object_rql());
	checked(rql, policy.pos, name, |create| matches!(create, AstCreate::Policy(_)))
}

impl Storage {
	fn placement(&self) -> Vec<String> {
		let mut settings = match &self.kind {
			StorageKind::Table => Vec::new(),
			StorageKind::Series {
				key,
			} => vec![format!("key: {}", quoted_name(key))],
			StorageKind::RingBuffer {
				capacity,
			} => vec![format!("capacity: {capacity}")],
		};
		if !self.partition.is_empty() {
			let by = braced(self.partition.iter().map(|column| quoted_name(column)));
			settings.push(format!("partition: {{ by: {by} }}"));
		}
		settings
	}

	fn row(&self) -> Option<String> {
		self.ttl.as_ref().map(|ttl| format!("row: {{ ttl: {} }}", ttl.as_str()))
	}
}

impl OperationKind {
	fn word(self) -> &'static str {
		match self {
			OperationKind::From => "from",
			OperationKind::Insert => "insert",
			OperationKind::Update => "update",
			OperationKind::Delete => "delete",
		}
	}
}

fn render_column(column: &Column) -> String {
	let ty = column.ty.to_string().to_lowercase();
	match column.required {
		true => format!("{}: {ty}", quoted_name(&column.name)),
		false => format!("{}: option({ty})", quoted_name(&column.name)),
	}
}

fn braced(entries: impl Iterator<Item = String>) -> String {
	format!("{{ {} }}", entries.collect::<Vec<_>>().join(", "))
}

fn with(settings: Vec<String>) -> String {
	match settings.is_empty() {
		true => String::new(),
		false => format!(" with {}", braced(settings.into_iter())),
	}
}

fn checked(rql: String, pos: Pos, object: String, is_expected: IsExpected) -> Result<Statement, DescribeError> {
	let wrong = |message: String| {
		DescribeError::in_file(
			DescribeFault::WrongExpression {
				message,
			},
			pos,
		)
	};
	let statements = parse(&Arc::from(rql.as_str())).map_err(|error| wrong(error.to_string()))?;
	let is_single = match statements.as_slice() {
		[statement] => matches!(statement.nodes.as_slice(), [Ast::Create(create)] if is_expected(create)),
		_ => false,
	};
	if !is_single {
		return Err(wrong("the result is not exactly one statement".to_string()));
	}
	Ok(Statement {
		rql,
		pos,
		object,
	})
}
