// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::{OnEmpty, WindowKind, WindowSize};
use reifydb_value::value::duration::Duration;

use super::WindowSettings;
use crate::window::coord::ByDateTime;

fn settings(pane: Option<Duration>) -> WindowSettings<ByDateTime> {
	let hour = Duration::from_hours(1).unwrap();
	WindowSettings {
		kind: WindowKind::Rolling {
			size: WindowSize::Duration(hour),
			lag: None,
			pane,
			on_empty: OnEmpty::Remove,
		},
		size: Some(hour),
		pane,
		lag: None,
		slide: None,
		gap: None,
		drop: Duration::from_seconds(30).unwrap(),
		immutable: None,
	}
}

#[test]
fn settings_carry_the_pane_as_none_and_as_some() {
	assert_eq!(settings(None).pane, None);
	let one_second = Duration::from_seconds(1).unwrap();
	assert_eq!(settings(Some(one_second)).pane, Some(one_second));
}
