// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use crate::{
	describe::{
		error::{DescribeError, DescribeFault},
		expression::{Expression, ExpressionPlace},
		model::{
			Column, ColumnValue, Computed, ComputedColumn, Content, Object, Step, Window, Written,
			WrittenDurability,
		},
		name::{ObjectPath, ParentNamespace, object_name},
		read::{
			settings::{A_TEXT, Columns, Located, Settings, fields_of, storage, window_kind},
			short::ShortWord,
			source::Source,
			types::ColumnTypes,
		},
	},
	document::{
		Directive,
		position::{Pos, Positioned},
		service::{FieldDefinition, TypeDefinition, TypeKind},
		value::Name,
	},
};

const STORAGES: [&str; 3] = ["table", "series", "ringbuffer"];
const WINDOW_KINDS: [&str; 4] = ["tumbling", "sliding", "rolling", "session"];

#[derive(Default)]
struct Annotations<'a> {
	storage: Option<&'a Positioned<Directive>>,
	from: Option<&'a Positioned<Directive>>,
	group: Option<&'a Positioned<Directive>>,
}

pub(crate) struct ReadField<'a> {
	pub(crate) column: Column,
	pub(crate) at: Pos,
	pub(crate) calculation: Option<Calculation<'a>>,
}

#[derive(Clone, Copy)]
pub(crate) struct Calculation<'a> {
	pub(crate) word: Option<ShortWord>,
	pub(crate) directive: &'a Positioned<Directive>,
}

pub(crate) struct Reader<'a> {
	pub(crate) source: Source<'a>,
	pub(crate) types: &'a ColumnTypes,
	pub(crate) parent: &'a ParentNamespace,
	pub(crate) objects: HashMap<&'a str, &'a TypeDefinition>,
}

impl<'a> Reader<'a> {
	pub(crate) fn object(
		&self,
		definition: &'a Positioned<TypeDefinition>,
	) -> Result<(Object, Pos), DescribeError> {
		let ty = &definition.node;
		let name = &ty.name;
		self.refuse_implements(ty)?;
		let annotations = self.annotations(ty)?;
		if annotations.storage.is_none() && annotations.from.is_none() {
			return Err(self.source.error(
				DescribeFault::MissingStorage {
					name: name.node.0.clone(),
				},
				name.pos,
			));
		}
		if let (None, Some(group)) = (annotations.from, annotations.group) {
			return Err(self.source.stray(group));
		}
		let columns = Columns::of(ty);
		let settings = self.storage_settings(&annotations)?;
		let (path, name_pos) = self.path(name, settings.as_ref())?;
		let storage = storage(settings.as_ref(), &columns)?;
		let fields = self.fields(ty)?;
		let content = match annotations.from {
			None => Content::Written(self.written(settings.as_ref(), &columns, fields)?),
			Some(from) => Content::Computed(self.computed(from, annotations.group, fields)?),
		};
		let object = Object {
			type_name: name.node.0.clone(),
			path,
			pos: definition.pos,
			storage,
			content,
		};
		Ok((object, name_pos))
	}

	pub(crate) fn refuse_implements(&self, ty: &TypeDefinition) -> Result<(), DescribeError> {
		match &ty.kind {
			TypeKind::Object {
				implements,
				..
			} if !implements.is_empty() => Err(self.source.unsupported("implements", implements[0].pos)),
			_ => Ok(()),
		}
	}

	fn annotations(&self, ty: &'a TypeDefinition) -> Result<Annotations<'a>, DescribeError> {
		let mut annotations = Annotations::default();
		for directive in &ty.directives {
			let name = directive.node.name.node.0.as_str();
			let slot = match name {
				"from" => &mut annotations.from,
				"window" | "aggregate" => &mut annotations.group,
				_ if STORAGES.contains(&name) => &mut annotations.storage,
				_ => return Err(self.source.stray(directive)),
			};
			if let Some(earlier) = slot.replace(directive) {
				if earlier.node.name.node.0 == name {
					return Err(self.source.repeated_annotation(directive));
				}
				let name_of_type = ty.name.node.0.clone();
				let fault = match name {
					"window" | "aggregate" => DescribeFault::SeveralGroups {
						name: name_of_type,
					},
					_ => DescribeFault::SeveralStorages {
						name: name_of_type,
					},
				};
				return Err(self.source.error(fault, directive.pos));
			}
		}
		Ok(annotations)
	}

	fn storage_settings(&self, annotations: &Annotations<'a>) -> Result<Option<Settings<'a>>, DescribeError> {
		let Some(storage) = annotations.storage else {
			return Ok(None);
		};
		let mut allowed = vec!["name", "namespace", "partition", "ttl"];
		match storage.node.name.node.0.as_str() {
			"series" => allowed.push("key"),
			"ringbuffer" => allowed.push("capacity"),
			_ => {}
		}
		if annotations.from.is_none() {
			allowed.extend(["time", "durability"]);
		}
		Settings::of(self.source, storage, &allowed).map(Some)
	}

	fn path(
		&self,
		type_name: &'a Positioned<Name>,
		settings: Option<&Settings<'a>>,
	) -> Result<(ObjectPath, Pos), DescribeError> {
		let text = |setting| settings.map_or(Ok(None), |settings| settings.text(setting, A_TEXT));
		let given = text("name")?;
		let inner = text("namespace")?;
		let name_pos = given.map_or(type_name.pos, |(_, at)| at);
		let name = match given {
			Some((name, _)) => name.to_string(),
			None => object_name(&type_name.node.0).map_err(|fault| self.source.error(fault, name_pos))?,
		};
		let name_path = ObjectPath::below(self.parent, None, &name)
			.map_err(|fault| self.source.error(fault, name_pos))?;
		let Some((inner, at)) = inner else {
			return Ok((name_path, name_pos));
		};
		let path = ObjectPath::below(self.parent, Some(inner), &name)
			.map_err(|fault| self.source.error(fault, at))?;
		Ok((path, name_pos))
	}

	pub(crate) fn fields(&self, ty: &'a TypeDefinition) -> Result<Vec<ReadField<'a>>, DescribeError> {
		let fields = fields_of(ty);
		if fields.is_empty() {
			return Err(self.source.unsupported("a type without fields", ty.name.pos));
		}
		let mut seen = HashSet::new();
		let mut read = Vec::with_capacity(fields.len());
		for field in fields {
			let name = &field.node.name;
			if !seen.insert(name.node.0.as_str()) {
				let field = name.node.0.clone();
				return Err(self.source.error(
					DescribeFault::RepeatedField {
						field,
					},
					name.pos,
				));
			}
			read.push(ReadField {
				column: self.column(&field.node)?,
				at: name.pos,
				calculation: self.field_calculation(&field.node)?,
			});
		}
		Ok(read)
	}

	fn column(&self, field: &FieldDefinition) -> Result<Column, DescribeError> {
		if let Some(argument) = field.arguments.first() {
			return Err(self.source.unsupported("argument", argument.pos));
		}
		let ty = &field.ty.node;
		if !ty.lists_nullable.is_empty() {
			return Err(self.source.unsupported("list", field.ty.pos));
		}
		if self.objects.contains_key(ty.name.0.as_str()) {
			return Err(self.source.unsupported("a field whose type is another type", field.ty.pos));
		}
		let value = self.types.find(&ty.name.0).ok_or_else(|| {
			self.source.error(
				DescribeFault::UnknownType {
					name: ty.name.0.clone(),
				},
				field.ty.pos,
			)
		})?;
		Ok(Column {
			name: field.name.node.0.clone(),
			ty: value.clone(),
			required: !ty.nullable,
		})
	}

	fn field_calculation(&self, field: &'a FieldDefinition) -> Result<Option<Calculation<'a>>, DescribeError> {
		let mut calculation: Option<Calculation<'a>> = None;
		for directive in &field.directives {
			let word = match directive.node.name.node.0.as_str() {
				"expr" => None,
				name => match ShortWord::parse(name) {
					None => return Err(self.source.stray(directive)),
					word => word,
				},
			};
			let read = Calculation {
				word,
				directive,
			};
			match calculation.replace(read) {
				None => {}
				Some(earlier) if earlier.word == word => {
					return Err(self.source.repeated_annotation(directive));
				}
				Some(_) => {
					let field = field.name.node.0.clone();
					return Err(self.source.error(
						DescribeFault::SeveralCalculations {
							field,
						},
						directive.pos,
					));
				}
			}
		}
		Ok(calculation)
	}

	pub(crate) fn calculation(
		&self,
		expression: &'a Positioned<Directive>,
		place: ExpressionPlace,
	) -> Result<Expression, DescribeError> {
		let (text, at) = Settings::of(self.source, expression, &["rql"])?.required_text("rql")?;
		Expression::parse(text, place).map_err(|fault| self.source.error(fault, at))
	}

	fn written(
		&self,
		settings: Option<&Settings<'a>>,
		columns: &Columns<'_>,
		fields: Vec<ReadField<'a>>,
	) -> Result<Written, DescribeError> {
		if let Some((field, calculation)) =
			fields.iter().find_map(|field| field.calculation.map(|calculation| (field, calculation)))
		{
			let field = field.column.name.clone();
			let annotation = calculation.directive.node.name.node.0.clone();
			return Err(self.source.error(
				DescribeFault::NeedlessExpression {
					field,
					annotation,
				},
				calculation.directive.pos,
			));
		}
		Ok(Written {
			time: settings.map_or(Ok(None), |settings| settings.column("time", columns))?,
			durability: settings.map_or(Ok(WrittenDurability::Unset), Settings::durability)?,
			columns: fields.into_iter().map(|field| field.column).collect(),
		})
	}

	fn computed(
		&self,
		from: &'a Positioned<Directive>,
		group: Option<&'a Positioned<Directive>>,
		fields: Vec<ReadField<'a>>,
	) -> Result<Computed, DescribeError> {
		let source = self.target(Settings::of(self.source, from, &["type"])?.required_text("type")?)?;
		let source_columns = Columns::of(source);
		let step = group.map(|group| self.group(group, &source_columns)).transpose()?;
		let columns = fields
			.into_iter()
			.map(|field| self.computed_column(field, step.as_ref(), &source_columns))
			.collect::<Result<Vec<_>, _>>()?;
		if let (
			Some(group),
			Some(Step::Aggregate {
				..
			}),
		) = (group, &step)
		{
			self.refuse_without_calculation(group, &columns)?;
		}
		Ok(Computed {
			source_type: source.name.node.0.clone(),
			columns,
			steps: step.into_iter().collect(),
		})
	}

	fn group(&self, group: &'a Positioned<Directive>, source: &Columns<'_>) -> Result<Step, DescribeError> {
		match group.node.name.node.0.as_str() {
			"aggregate" => self.aggregate(group, source),
			_ => self.window(group, source).map(Step::Window),
		}
	}

	fn aggregate(&self, aggregate: &'a Positioned<Directive>, source: &Columns<'_>) -> Result<Step, DescribeError> {
		Ok(Step::Aggregate {
			by: Settings::of(self.source, aggregate, &["by"])?.columns("by", source)?,
		})
	}

	fn refuse_without_calculation(
		&self,
		aggregate: &Positioned<Directive>,
		columns: &[ComputedColumn],
	) -> Result<(), DescribeError> {
		if columns.iter().any(|column| matches!(column.value, ColumnValue::Expression(_))) {
			return Ok(());
		}
		let annotation = aggregate.node.name.node.0.clone();
		Err(self.source.error(
			DescribeFault::MissingCalculation {
				annotation,
			},
			aggregate.pos,
		))
	}

	pub(crate) fn target(&self, (name, at): Located<'_>) -> Result<&'a TypeDefinition, DescribeError> {
		self.objects.get(name).copied().ok_or_else(|| {
			self.source.error(
				DescribeFault::UnknownObject {
					name: name.to_string(),
				},
				at,
			)
		})
	}

	fn computed_column(
		&self,
		field: ReadField<'a>,
		step: Option<&Step>,
		source: &Columns<'_>,
	) -> Result<ComputedColumn, DescribeError> {
		let name = &field.column.name;
		let value = match (field.calculation, step) {
			(Some(calculation), _) => ColumnValue::Expression(match calculation.word {
				None => self.calculation(calculation.directive, ExpressionPlace::View)?,
				Some(word) => self.short_calculation(word, calculation.directive, step, source)?,
			}),
			(None, Some(step)) if !step.by().contains(name) => {
				let field_name = name.clone();
				return Err(self.source.error(
					DescribeFault::MissingExpression {
						field: field_name,
					},
					field.at,
				));
			}
			(None, _) => {
				source.find(name).map_err(|fault| self.source.error(fault, field.at))?;
				ColumnValue::SameName
			}
		};
		if field.column.required
			&& let Some(column) = maybe_none(name, &value, source)
		{
			let fault = DescribeFault::MaybeNone {
				field: name.clone(),
				column: column.to_string(),
				object: source.object.to_string(),
			};
			return Err(self.source.error(fault, field.at));
		}
		Ok(ComputedColumn {
			column: field.column,
			value,
		})
	}

	fn window(&self, window: &'a Positioned<Directive>, source: &Columns<'_>) -> Result<Window, DescribeError> {
		let allowed = ["by", "drop", "immutable"].into_iter().chain(WINDOW_KINDS).collect::<Vec<_>>();
		let settings = Settings::of(self.source, window, &allowed)?;
		let is_kind = |name: &&'a Positioned<Name>| WINDOW_KINDS.contains(&name.node.0.as_str());
		let kinds =
			window.node.arguments.iter().map(|argument| &argument.name).filter(is_kind).collect::<Vec<_>>();
		let [kind] = kinds.as_slice() else {
			return Err(self.source.error(
				DescribeFault::WindowKinds {
					given: kinds.len(),
				},
				window.pos,
			));
		};
		Ok(Window {
			by: settings.columns("by", source)?,
			kind: window_kind(&settings, kind)?,
			drop: settings.span("drop")?,
			immutable: settings.immutable()?,
		})
	}
}

fn maybe_none<'a>(name: &'a str, value: &'a ColumnValue, source: &Columns<'_>) -> Option<&'a str> {
	match value {
		ColumnValue::SameName => source.can_be_none(name).then_some(name),
		ColumnValue::Expression(expression) => expression.untested().find(|column| source.can_be_none(column)),
	}
}
