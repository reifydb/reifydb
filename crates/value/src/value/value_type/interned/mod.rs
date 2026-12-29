// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cmp::Ordering,
	collections::HashMap,
	fmt,
	hash::{DefaultHasher, Hash, Hasher},
	ops::Deref,
	ptr,
	sync::{Arc, LazyLock, Mutex, Weak},
};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::value::value_type::type_spec::TypeSpec;

pub type RecordFields = Vec<(String, TypeSpec)>;

mod sealed {
	pub trait Sealed {}
}

pub trait Intern: sealed::Sealed + Eq + Ord + Hash + fmt::Debug + Sized + 'static {
	#[doc(hidden)]
	fn index() -> &'static Index<Self>;
}

pub struct Index<T: Intern> {
	live: Mutex<HashMap<u64, Vec<Weak<Node<T>>>>>,
}

impl<T: Intern> Index<T> {
	fn new() -> Self {
		Self {
			live: Mutex::new(HashMap::new()),
		}
	}
}

struct Node<T: Intern> {
	part: T,
}

impl<T: Intern> Drop for Node<T> {
	fn drop(&mut self) {
		let key = content_hash(&self.part);
		let mut live = T::index().live.lock().expect("the live type index lock is not poisoned");
		if let Some(notes) = live.get_mut(&key) {
			notes.retain(|note| !ptr::eq(note.as_ptr(), self));
			if notes.is_empty() {
				live.remove(&key);
			}
		}
	}
}

fn content_hash<T: Hash>(part: &T) -> u64 {
	let mut hasher = DefaultHasher::new();
	part.hash(&mut hasher);
	hasher.finish()
}

pub struct Interned<T: Intern>(Arc<Node<T>>);

impl<T: Intern> Interned<T> {
	pub fn of(part: T) -> Self {
		let key = content_hash(&part);
		let mut passed: Vec<Arc<Node<T>>> = Vec::new();
		let mut live = T::index().live.lock().expect("the live type index lock is not poisoned");
		let notes = live.entry(key).or_default();
		let mut found = None;
		for note in notes.iter() {
			match note.upgrade() {
				Some(node) if found.is_none() && node.part == part => found = Some(node),
				Some(node) => passed.push(node),
				None => {}
			}
		}
		let node = match found {
			Some(node) => {
				drop(live);
				drop(part);
				node
			}
			None => {
				let node = Arc::new(Node {
					part,
				});
				notes.push(Arc::downgrade(&node));
				drop(live);
				node
			}
		};
		drop(passed);
		Interned(node)
	}
}

impl<T: Intern> Clone for Interned<T> {
	fn clone(&self) -> Self {
		Interned(self.0.clone())
	}
}

impl<T: Intern> Deref for Interned<T> {
	type Target = T;

	fn deref(&self) -> &T {
		&self.0.part
	}
}

impl<T: Intern> PartialEq for Interned<T> {
	fn eq(&self, other: &Self) -> bool {
		Arc::ptr_eq(&self.0, &other.0) || self.0.part == other.0.part
	}
}

impl<T: Intern> Eq for Interned<T> {}

impl<T: Intern> Hash for Interned<T> {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.0.part.hash(state);
	}
}

impl<T: Intern> PartialOrd for Interned<T> {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl<T: Intern> Ord for Interned<T> {
	fn cmp(&self, other: &Self) -> Ordering {
		if Arc::ptr_eq(&self.0, &other.0) {
			return Ordering::Equal;
		}
		self.0.part.cmp(&other.0.part)
	}
}

impl<T: Intern> fmt::Debug for Interned<T> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		self.0.part.fmt(f)
	}
}

impl<T: Intern + Serialize> Serialize for Interned<T> {
	fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
		self.0.part.serialize(serializer)
	}
}

impl<'de, T: Intern + Deserialize<'de>> Deserialize<'de> for Interned<T> {
	fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		T::deserialize(deserializer).map(Interned::of)
	}
}

static SPECS: LazyLock<Index<TypeSpec>> = LazyLock::new(Index::new);
static FIELDS: LazyLock<Index<RecordFields>> = LazyLock::new(Index::new);
static ELEMENTS: LazyLock<Index<Vec<TypeSpec>>> = LazyLock::new(Index::new);
static NAMES: LazyLock<Index<String>> = LazyLock::new(Index::new);

impl sealed::Sealed for TypeSpec {}

impl Intern for TypeSpec {
	fn index() -> &'static Index<Self> {
		&SPECS
	}
}

impl sealed::Sealed for RecordFields {}

impl Intern for RecordFields {
	fn index() -> &'static Index<Self> {
		&FIELDS
	}
}

impl sealed::Sealed for Vec<TypeSpec> {}

impl Intern for Vec<TypeSpec> {
	fn index() -> &'static Index<Self> {
		&ELEMENTS
	}
}

impl sealed::Sealed for String {}

impl Intern for String {
	fn index() -> &'static Index<Self> {
		&NAMES
	}
}

#[cfg(test)]
mod tests;
