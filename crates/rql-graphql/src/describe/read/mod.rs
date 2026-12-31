// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	mem::take,
};

use crate::{
	describe::{
		error::{DescribeError, DescribeFault, DescribedDocument},
		model::{Content, Object, Project},
		name::ParentNamespace,
		read::{reader::Reader, source::Source, types::ColumnTypes},
	},
	document::{Document, service::TypeDefinition},
};

mod policy;
mod reader;
mod settings;
mod short;
mod source;
pub(crate) mod types;

pub(crate) fn read_project(
	document: &Document,
	types: &ColumnTypes,
	parent: &ParentNamespace,
) -> Result<Project, DescribeError> {
	let source = Source::new(document, DescribedDocument::File);
	let mut objects = HashMap::new();
	let mut names = HashSet::new();
	let definitions = source.types()?;
	for definition in &definitions {
		let name = definition.node.name.node.0.as_str();
		if types.find(name).is_some() || !names.insert(name) {
			return Err(source.repeated_type(&definition.node.name));
		}
		if !is_policy(&definition.node) {
			objects.insert(name, &definition.node);
		}
	}
	let reader = Reader {
		source,
		types,
		parent,
		objects,
	};
	let mut project = Project {
		objects: Vec::new(),
		policies: Vec::new(),
	};
	let mut paths = HashSet::new();
	for definition in definitions {
		if is_policy(&definition.node) {
			project.policies.push(reader.policy(definition)?);
			continue;
		}
		let (object, name_pos) = reader.object(definition)?;
		if !paths.insert(object.path.clone()) {
			let object = object.path.plain();
			return Err(source.error(
				DescribeFault::RepeatedObject {
					object,
				},
				name_pos,
			));
		}
		project.objects.push(object);
	}
	Ok(project)
}

pub(crate) fn sort_by_source(mut project: Project) -> Result<Project, DescribeError> {
	let mut open = take(&mut project.objects).into_iter().map(Some).collect::<Vec<_>>();
	let indexes = open
		.iter()
		.flatten()
		.enumerate()
		.map(|(index, object)| (object.type_name.clone(), index))
		.collect::<HashMap<_, _>>();
	let is_written = |object: &Object| matches!(object.content, Content::Written(_));
	project.objects.extend(open.iter_mut().filter_map(|object| object.take_if(|object| is_written(object))));
	for start in 0..open.len() {
		let mut chain = Vec::new();
		let mut in_chain = HashSet::new();
		let mut next = start;
		while let Some(object) = &open[next] {
			if !in_chain.insert(next) {
				return Err(cycle(&open, &chain, next));
			}
			chain.push(next);
			next = match &object.content {
				Content::Computed(computed) => indexes[&computed.source_type],
				Content::Written(_) => break,
			};
		}
		project.objects.extend(chain.into_iter().rev().filter_map(|index| open[index].take()));
	}
	Ok(project)
}

fn cycle(open: &[Option<Object>], chain: &[usize], repeated: usize) -> DescribeError {
	let mut circle = chain.iter().copied().skip_while(|index| *index != repeated).collect::<Vec<_>>();
	circle.sort_unstable();
	let objects = circle.iter().filter_map(|index| open[*index].as_ref()).collect::<Vec<_>>();
	let types = objects.iter().map(|object| object.type_name.clone()).collect();
	DescribeError::in_file(
		DescribeFault::SourceCycle {
			types,
		},
		objects[0].pos,
	)
}

fn is_policy(ty: &TypeDefinition) -> bool {
	ty.directives.iter().any(|directive| directive.node.name.node.0 == "policy")
}
