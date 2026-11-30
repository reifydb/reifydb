// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc};

use serde::{Deserialize, Serialize};

use crate::value::Value;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Params {
	#[default]
	None,
	Ordinal(Arc<Vec<Value>>),
	Named(Arc<HashMap<String, Value>>),
}

impl Params {
	pub fn get_ordinal(&self, index: usize) -> Option<&Value> {
		match self {
			Params::Ordinal(values) => values.get(index),
			_ => None,
		}
	}

	pub fn get_named(&self, name: &str) -> Option<&Value> {
		match self {
			Params::Named(map) => map.get(name),
			_ => None,
		}
	}

	pub fn empty() -> Params {
		Params::None
	}
}

impl From<()> for Params {
	fn from(_: ()) -> Self {
		Params::None
	}
}

impl From<Vec<Value>> for Params {
	fn from(values: Vec<Value>) -> Self {
		Params::Ordinal(Arc::new(values))
	}
}

impl From<HashMap<String, Value>> for Params {
	fn from(map: HashMap<String, Value>) -> Self {
		Params::Named(Arc::new(map))
	}
}

impl<const N: usize> From<[Value; N]> for Params {
	fn from(values: [Value; N]) -> Self {
		Params::Ordinal(Arc::new(values.to_vec()))
	}
}

#[macro_export]
macro_rules! params {

    { $($key:tt : $value:expr),+ $(,)? } => {
        {
            let mut map = ::std::collections::HashMap::new();
            $(
                map.insert($crate::params_key!($key), $crate::value::into::IntoValue::into_value($value));
            )*
            $crate::params::Params::Named(::std::sync::Arc::new(map))
        }
    };


    [] => {
        $crate::params::Params::None
    };


    [ $($value:expr),+ $(,)? ] => {
        {
            let values = vec![
                $($crate::value::into::IntoValue::into_value($value)),*
            ];
            $crate::params::Params::Ordinal(::std::sync::Arc::new(values))
        }
    };
}

#[macro_export]
#[doc(hidden)]
macro_rules! params_key {
	($key:ident) => {
		stringify!($key).to_string()
	};
	($key:literal) => {
		$key.to_string()
	};
}

#[cfg(test)]
pub mod tests;
