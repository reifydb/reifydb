// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::check::{
	directive_lists,
	error::{CheckError, Fault},
	fault_at, fault_at_second, repeated,
	scope::Scope,
};

pub(crate) fn check(scope: &Scope<'_>, errors: &mut Vec<CheckError>) {
	for (location, directives) in directive_lists(scope.document) {
		for directive in directives {
			let name = &directive.node.name.node.0;
			let fault = match scope.schema.directive(name) {
				None => Fault::UnknownDirective {
					directive: name.clone(),
				},
				Some(entry) if !entry.locations.contains(&location) => Fault::MisplacedDirective {
					directive: name.clone(),
				},
				Some(_) => continue,
			};
			errors.push(fault_at(fault, directive.pos));
		}
		for (name, group) in repeated(directives, |directive| directive.node.name.node.0.as_str()) {
			if scope.schema.directive(name).is_some_and(|entry| !entry.repeatable) {
				errors.push(fault_at_second(
					Fault::RepeatedDirective {
						directive: name.to_string(),
					},
					group.iter().map(|directive| directive.pos).collect(),
				));
			}
		}
	}
}
