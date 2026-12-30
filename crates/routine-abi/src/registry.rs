// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	mem,
	ops::Deref,
	sync::Arc,
};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_runtime::sync::rwlock::RwLock;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::sumtype::VariantRef;

use super::{Function, FunctionKind, Generator, Procedure};

pub const BUILTIN_FUNCTION_PREFIX: &str = "system::builtin::functions::";

pub const BUILTIN_PROCEDURE_PREFIX: &str = "system::builtin::procedures::";

pub const BUILTIN_GENERATOR_PREFIX: &str = "system::builtin::generators::";

#[derive(Clone)]
pub struct Routines(Arc<RoutinesInner>);

impl Routines {
	pub fn empty() -> Routines {
		Routines::builder().configure()
	}

	pub fn builder() -> RoutinesConfigurator {
		RoutinesConfigurator {
			functions: HashMap::new(),
			function_aliases: HashMap::new(),
			procedures: HashMap::new(),
			generators: HashMap::new(),
			deferred_handlers: Vec::new(),
		}
	}
}

impl Deref for Routines {
	type Target = RoutinesInner;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

pub struct RoutinesInner {
	functions: HashMap<String, Arc<dyn Function>>,
	function_aliases: HashMap<String, String>,
	procedures: HashMap<String, Arc<dyn Procedure>>,
	generators: HashMap<String, Arc<dyn Generator>>,
	builtin_function_namespaces: HashSet<String>,
	builtin_procedure_namespaces: HashSet<String>,
	builtin_generator_namespaces: HashSet<String>,
	handlers: RwLock<EventHandlerState>,
}

struct EventHandlerState {
	resolved: HashMap<VariantRef, Vec<Arc<dyn Procedure>>>,
	deferred: Vec<(String, Arc<dyn Procedure>)>,
}

impl RoutinesInner {
	pub fn get_function(&self, name: &str) -> Option<Arc<dyn Function>> {
		if let Some(f) = self.functions.get(name) {
			return Some(f.clone());
		}
		let first_segment = name.split_once("::").map(|(ns, _)| ns)?;
		if self.builtin_function_namespaces.contains(first_segment) {
			let canonical = format!("{BUILTIN_FUNCTION_PREFIX}{name}");
			return self.functions.get(&canonical).cloned();
		}
		None
	}

	pub fn get_procedure(&self, name: &str) -> Option<Arc<dyn Procedure>> {
		if let Some(p) = self.procedures.get(name) {
			return Some(p.clone());
		}
		let first_segment = name.split_once("::").map(|(ns, _)| ns)?;
		if self.builtin_procedure_namespaces.contains(first_segment) {
			let canonical = format!("{BUILTIN_PROCEDURE_PREFIX}{name}");
			return self.procedures.get(&canonical).cloned();
		}
		None
	}

	pub fn get_generator(&self, name: &str) -> Option<Arc<dyn Generator>> {
		if let Some(g) = self.generators.get(name) {
			return Some(g.clone());
		}
		let first_segment = name.split_once("::").map(|(ns, _)| ns)?;
		if self.builtin_generator_namespaces.contains(first_segment) {
			let canonical = format!("{BUILTIN_GENERATOR_PREFIX}{name}");
			return self.generators.get(&canonical).cloned();
		}
		None
	}

	pub fn has_function(&self, name: &str) -> bool {
		self.get_function(name).is_some()
	}

	pub fn list_functions(&self) -> Vec<FunctionEntry> {
		self.functions
			.iter()
			.map(|(key, function)| FunctionEntry {
				name: display_name(key, BUILTIN_FUNCTION_PREFIX).to_string(),
				function: function.clone(),
				alias_of: self
					.function_aliases
					.get(key)
					.map(|canonical| display_name(canonical, BUILTIN_FUNCTION_PREFIX).to_string()),
			})
			.collect()
	}

	pub fn list_generators(&self) -> Vec<(String, Arc<dyn Generator>)> {
		self.generators
			.iter()
			.map(|(key, generator)| {
				(display_name(key, BUILTIN_GENERATOR_PREFIX).to_string(), generator.clone())
			})
			.collect()
	}

	pub fn get_scalar_function(&self, name: &str) -> Option<Arc<dyn Function>> {
		self.get_function(name).filter(|f| f.kinds().contains(&FunctionKind::Scalar))
	}

	pub fn get_aggregate_function(&self, name: &str) -> Option<Arc<dyn Function>> {
		self.get_function(name).filter(|f| f.kinds().contains(&FunctionKind::Aggregate))
	}

	pub fn get_handlers(
		&self,
		catalog: &Catalog,
		txn: &mut Transaction<'_>,
		variant: VariantRef,
	) -> Vec<Arc<dyn Procedure>> {
		{
			let mut state = self.handlers.write();
			if !state.deferred.is_empty() {
				let deferred = mem::take(&mut state.deferred);
				let mut still_deferred = Vec::new();
				for (path, handler) in deferred {
					match resolve_event_path(&path, catalog, txn) {
						Ok(resolved) => {
							state.resolved.entry(resolved).or_default().push(handler);
						}
						Err(_) => still_deferred.push((path, handler)),
					}
				}
				state.deferred = still_deferred;
			}
		}
		let state = self.handlers.read();
		state.resolved.get(&variant).map(|hs| hs.to_vec()).unwrap_or_default()
	}
}

pub struct RoutinesConfigurator {
	functions: HashMap<String, Arc<dyn Function>>,
	function_aliases: HashMap<String, String>,
	procedures: HashMap<String, Arc<dyn Procedure>>,
	generators: HashMap<String, Arc<dyn Generator>>,
	deferred_handlers: Vec<(String, Arc<dyn Procedure>)>,
}

impl RoutinesConfigurator {
	pub fn has_function(&self, name: &str) -> bool {
		self.functions.contains_key(name)
	}

	pub fn register_function(mut self, routine: Arc<dyn Function>) -> Self {
		self.functions.insert(routine.info().name.clone(), routine);
		self
	}

	pub fn register_procedure(mut self, routine: Arc<dyn Procedure>) -> Self {
		self.procedures.insert(routine.info().name.clone(), routine);
		self
	}

	pub fn register_generator(mut self, routine: Arc<dyn Generator>) -> Self {
		self.generators.insert(routine.info().name.clone(), routine);
		self
	}

	pub fn register_builtin_function(mut self, routine: Arc<dyn Function>) -> Self {
		let key = format!("{BUILTIN_FUNCTION_PREFIX}{}", routine.info().name);
		self.functions.insert(key, routine);
		self
	}

	pub fn register_builtin_procedure(mut self, routine: Arc<dyn Procedure>) -> Self {
		let key = format!("{BUILTIN_PROCEDURE_PREFIX}{}", routine.info().name);
		self.procedures.insert(key, routine);
		self
	}

	pub fn register_builtin_generator(mut self, routine: Arc<dyn Generator>) -> Self {
		let key = format!("{BUILTIN_GENERATOR_PREFIX}{}", routine.info().name);
		self.generators.insert(key, routine);
		self
	}

	pub fn register_builtin_function_alias(mut self, alias: &str, canonical: &str) -> Self {
		let canonical_key = format!("{BUILTIN_FUNCTION_PREFIX}{canonical}");
		let alias_key = format!("{BUILTIN_FUNCTION_PREFIX}{alias}");
		if let Some(routine) = self.functions.get(&canonical_key).cloned() {
			self.functions.insert(alias_key.clone(), routine);
			self.function_aliases.insert(alias_key, canonical_key);
		}
		self
	}

	pub fn configure(self) -> Routines {
		let builtin_function_namespaces =
			collect_builtin_namespaces(self.functions.keys(), BUILTIN_FUNCTION_PREFIX);
		let builtin_procedure_namespaces =
			collect_builtin_namespaces(self.procedures.keys(), BUILTIN_PROCEDURE_PREFIX);
		let builtin_generator_namespaces =
			collect_builtin_namespaces(self.generators.keys(), BUILTIN_GENERATOR_PREFIX);
		Routines(Arc::new(RoutinesInner {
			functions: self.functions,
			function_aliases: self.function_aliases,
			procedures: self.procedures,
			generators: self.generators,
			builtin_function_namespaces,
			builtin_procedure_namespaces,
			builtin_generator_namespaces,
			handlers: RwLock::new(EventHandlerState {
				resolved: HashMap::new(),
				deferred: self.deferred_handlers,
			}),
		}))
	}
}

pub struct FunctionEntry {
	pub name: String,
	pub function: Arc<dyn Function>,
	pub alias_of: Option<String>,
}

fn display_name<'a>(key: &'a str, prefix: &str) -> &'a str {
	key.strip_prefix(prefix).unwrap_or(key)
}

fn collect_builtin_namespaces<'a, I: Iterator<Item = &'a String>>(keys: I, prefix: &str) -> HashSet<String> {
	keys.filter_map(|k| k.strip_prefix(prefix))
		.filter_map(|tail| tail.split_once("::").map(|(ns, _)| ns.to_string()))
		.collect()
}

fn resolve_event_path(path: &str, catalog: &Catalog, txn: &mut Transaction<'_>) -> Result<VariantRef, String> {
	let parts: Vec<&str> = path.split("::").collect();
	if parts.len() != 3 {
		return Err(format!(
			"Invalid event path '{}': expected format 'namespace::event_name::VariantName'",
			path
		));
	}
	let (namespace_name, event_name, variant_name) = (parts[0], parts[1], parts[2]);

	let namespace = catalog
		.find_namespace_by_name(txn, namespace_name)
		.map_err(|e| format!("find_namespace_by_name failed: {e}"))?
		.ok_or_else(|| format!("Namespace '{}' not found", namespace_name))?;

	let sumtype = catalog
		.find_sumtype_by_name(txn, namespace.id(), event_name)
		.map_err(|e| format!("find_sumtype_by_name failed: {e}"))?
		.ok_or_else(|| format!("SumType '{}' not found in namespace '{}'", event_name, namespace_name))?;

	let variant_name_lower = variant_name.to_lowercase();
	let variant = sumtype.variants.iter().find(|v| v.name == variant_name_lower).ok_or_else(|| {
		format!("Variant '{}' not found in sumtype '{}::{}'", variant_name, namespace_name, event_name)
	})?;

	Ok(VariantRef {
		sumtype_id: sumtype.id,
		variant_tag: variant.tag,
	})
}
