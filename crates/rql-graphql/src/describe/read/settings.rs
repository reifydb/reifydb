// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use crate::{
	describe::{
		error::{DescribeError, DescribeFault},
		model::{Immutable, SpanText, Storage, StorageKind, WindowKind, WrittenDurability},
		read::source::Source,
	},
	document::{
		Directive, ValueId,
		position::{Pos, Positioned},
		service::{FieldDefinition, TypeDefinition, TypeKind},
		value::{Name, Value},
	},
};

pub(crate) const A_TEXT: &str = "a text";
const A_LIST: &str = "a list of texts";
const A_SPAN: &str = "a duration such as \"15s\"";

pub(crate) type Located<'a> = (&'a str, Pos);

pub(crate) struct Settings<'a> {
	source: Source<'a>,
	annotation: &'a str,
	at: Pos,
	pub(crate) values: HashMap<&'a str, &'a Positioned<Value>>,
}

impl<'a> Settings<'a> {
	pub(crate) fn of(
		source: Source<'a>,
		directive: &'a Positioned<Directive>,
		allowed: &[&str],
	) -> Result<Self, DescribeError> {
		let mut settings = Self {
			source,
			annotation: &directive.node.name.node.0,
			at: directive.pos,
			values: HashMap::new(),
		};
		for argument in &directive.node.arguments {
			settings.insert(&argument.name, argument.value, allowed)?;
		}
		Ok(settings)
	}

	fn inside(&self, setting: &'a str, at: Pos, allowed: &[&str]) -> Result<Self, DescribeError> {
		let value = self.values[setting];
		let Value::Object(entries) = &value.node else {
			return Err(self.wrong(setting, "settings in { }", value.pos));
		};
		let mut settings = Self {
			source: self.source,
			annotation: self.annotation,
			at,
			values: HashMap::new(),
		};
		for (name, value) in entries {
			settings.insert(name, *value, allowed)?;
		}
		Ok(settings)
	}

	fn insert(
		&mut self,
		name: &'a Positioned<Name>,
		value: ValueId,
		allowed: &[&str],
	) -> Result<(), DescribeError> {
		let annotation = self.annotation.to_string();
		let setting = name.node.0.clone();
		if !allowed.contains(&setting.as_str()) {
			return Err(self.source.error(
				DescribeFault::UnknownSetting {
					annotation,
					setting,
				},
				name.pos,
			));
		}
		if self.values.insert(&name.node.0, self.source.document.value(value)).is_some() {
			return Err(self.source.error(
				DescribeFault::RepeatedSetting {
					annotation,
					setting,
				},
				name.pos,
			));
		}
		Ok(())
	}

	pub(crate) fn wrong(&self, setting: &str, expected: &str, at: Pos) -> DescribeError {
		let fault = DescribeFault::WrongSetting {
			setting: setting.to_string(),
			expected: expected.to_string(),
		};
		self.source.error(fault, at)
	}

	pub(crate) fn required<T>(&self, setting: &str, value: Option<T>) -> Result<T, DescribeError> {
		value.ok_or_else(|| {
			let fault = DescribeFault::MissingSetting {
				annotation: self.annotation.to_string(),
				setting: setting.to_string(),
			};
			self.source.error(fault, self.at)
		})
	}

	pub(crate) fn text(&self, setting: &str, expected: &str) -> Result<Option<Located<'a>>, DescribeError> {
		match self.values.get(setting) {
			None => Ok(None),
			Some(Positioned {
				pos,
				node: Value::String(text),
			}) => Ok(Some((text, *pos))),
			Some(value) => Err(self.wrong(setting, expected, value.pos)),
		}
	}

	pub(crate) fn required_text(&self, setting: &str) -> Result<Located<'a>, DescribeError> {
		self.required(setting, self.text(setting, A_TEXT)?)
	}

	pub(crate) fn texts(&self, setting: &str) -> Result<Vec<Located<'a>>, DescribeError> {
		let Some(value) = self.values.get(setting) else {
			return Ok(Vec::new());
		};
		let Value::List(entries) = &value.node else {
			return Err(self.wrong(setting, A_LIST, value.pos));
		};
		let texts = entries.iter().map(|entry| match self.source.document.value(*entry) {
			Positioned {
				pos,
				node: Value::String(text),
			} => Ok((text.as_str(), *pos)),
			other => Err(self.wrong(setting, A_LIST, other.pos)),
		});
		texts.collect()
	}

	pub(crate) fn span(&self, setting: &str) -> Result<Option<SpanText>, DescribeError> {
		let text = self.text(setting, A_SPAN)?;
		text.map(|(text, at)| SpanText::parse(text).ok_or_else(|| self.wrong(setting, A_SPAN, at))).transpose()
	}

	fn required_span(&self, setting: &str) -> Result<SpanText, DescribeError> {
		self.required(setting, self.span(setting)?)
	}

	pub(crate) fn column(&self, setting: &str, of: &Columns<'_>) -> Result<Option<String>, DescribeError> {
		self.text(setting, A_TEXT)?.map(|column| self.known(column, of)).transpose()
	}

	pub(crate) fn columns(&self, setting: &str, of: &Columns<'_>) -> Result<Vec<String>, DescribeError> {
		self.texts(setting)?.into_iter().map(|column| self.known(column, of)).collect()
	}

	fn known(&self, (column, at): Located<'_>, of: &Columns<'_>) -> Result<String, DescribeError> {
		of.find(column).map_err(|fault| self.source.error(fault, at))
	}

	fn capacity(&self) -> Result<u64, DescribeError> {
		let value = self.required("capacity", self.values.get("capacity"))?;
		let capacity = match &value.node {
			Value::Number(digits) => digits.parse().ok().filter(|capacity| *capacity > 0),
			_ => None,
		};
		capacity.ok_or_else(|| self.wrong("capacity", "a whole number above zero", value.pos))
	}

	pub(crate) fn durability(&self) -> Result<WrittenDurability, DescribeError> {
		match self.values.get("durability") {
			None => Ok(WrittenDurability::Unset),
			Some(value) if value.node == Value::Enum(Name("VOLATILE".to_string())) => {
				Ok(WrittenDurability::Volatile)
			}
			Some(value) => Err(self.wrong("durability", "VOLATILE", value.pos)),
		}
	}

	pub(crate) fn immutable(&self) -> Result<Option<Immutable>, DescribeError> {
		let Some(value) = self.values.get("immutable") else {
			return Ok(None);
		};
		let immutable = match &value.node {
			Value::Boolean(true) => Some(Immutable::Always),
			Value::Boolean(false) => Some(Immutable::Never),
			Value::String(text) => SpanText::parse(text).map(Immutable::After),
			_ => None,
		};
		let expected = format!("true, false or {A_SPAN}");
		immutable.map(Some).ok_or_else(|| self.wrong("immutable", &expected, value.pos))
	}
}

pub(crate) struct Columns<'a> {
	pub(crate) object: &'a str,
	required: HashMap<&'a str, bool>,
}

impl<'a> Columns<'a> {
	pub(crate) fn of(ty: &'a TypeDefinition) -> Self {
		Self {
			object: &ty.name.node.0,
			required: fields_of(ty)
				.iter()
				.map(|field| (field.node.name.node.0.as_str(), !field.node.ty.node.nullable))
				.collect(),
		}
	}

	pub(crate) fn find(&self, column: &str) -> Result<String, DescribeFault> {
		match self.required.contains_key(column) {
			true => Ok(column.to_string()),
			false => Err(DescribeFault::UnknownColumn {
				column: column.to_string(),
				object: self.object.to_string(),
			}),
		}
	}

	pub(crate) fn can_be_none(&self, column: &str) -> bool {
		self.required.get(column) == Some(&false)
	}
}

pub(crate) fn fields_of(ty: &TypeDefinition) -> &[Positioned<FieldDefinition>] {
	match &ty.kind {
		TypeKind::Object {
			fields,
			..
		} => fields,
		_ => &[],
	}
}

pub(crate) fn storage(settings: Option<&Settings<'_>>, columns: &Columns<'_>) -> Result<Storage, DescribeError> {
	let Some(settings) = settings else {
		return Ok(Storage {
			kind: StorageKind::Table,
			partition: Vec::new(),
			ttl: None,
		});
	};
	let kind = match settings.annotation {
		"series" => StorageKind::Series {
			key: settings.required("key", settings.column("key", columns)?)?,
		},
		"ringbuffer" => StorageKind::RingBuffer {
			capacity: settings.capacity()?,
		},
		_ => StorageKind::Table,
	};
	Ok(Storage {
		kind,
		partition: settings.columns("partition", columns)?,
		ttl: settings.span("ttl")?,
	})
}

pub(crate) fn window_kind<'a>(
	settings: &Settings<'a>,
	kind: &'a Positioned<Name>,
) -> Result<WindowKind, DescribeError> {
	let inside = |allowed: &[&str]| settings.inside(&kind.node.0, kind.pos, allowed);
	Ok(match kind.node.0.as_str() {
		"tumbling" => WindowKind::Tumbling {
			duration: inside(&["duration"])?.required_span("duration")?,
		},
		"sliding" => {
			let inside = inside(&["duration", "slide"])?;
			WindowKind::Sliding {
				duration: inside.required_span("duration")?,
				slide: inside.required_span("slide")?,
			}
		}
		"rolling" => {
			let inside = inside(&["duration", "pane", "lag"])?;
			WindowKind::Rolling {
				duration: inside.required_span("duration")?,
				pane: inside.span("pane")?,
				lag: inside.span("lag")?,
			}
		}
		_ => WindowKind::Session {
			gap: inside(&["gap"])?.required_span("gap")?,
		},
	})
}
