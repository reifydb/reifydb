// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_core::{
	common::SourceVersion,
	delta::{Delta, RemoveAnnounce, SetPre},
	key::any::TaggedKey,
	wal::CommitLayer,
};

use crate::multi::types::DeltaEntry;

#[derive(Debug, Clone)]
enum OptimizedDeltaState {
	Set {
		bytes: EncodedBytes,
		pre: SetPre,
	},

	Remove {
		announce: RemoveAnnounce,
	},

	Cancelled,
}

pub fn optimize_deltas(
	deltas: impl IntoIterator<Item = Delta>,
	committed: &BTreeMap<TaggedKey, EncodedBytes>,
) -> Vec<Delta> {
	let deltas: Vec<Delta> = deltas.into_iter().collect();
	let collided = {
		let mut seen: BTreeSet<&TaggedKey> = BTreeSet::new();
		!deltas.iter().all(|delta| seen.insert(delta.key()))
	};
	if !collided {
		return deltas;
	}
	optimize_collided(deltas, committed)
}

fn with_pre(announce: RemoveAnnounce, pre: EncodedBytes) -> RemoveAnnounce {
	match announce {
		RemoveAnnounce::Silent => RemoveAnnounce::Silent,
		RemoveAnnounce::Announced {
			..
		} => RemoveAnnounce::Announced {
			pre,
		},
		RemoveAnnounce::Unobserved {
			..
		} => RemoveAnnounce::Unobserved {
			pre,
		},
	}
}

fn optimize_collided(deltas: Vec<Delta>, committed: &BTreeMap<TaggedKey, EncodedBytes>) -> Vec<Delta> {
	let mut key_states: BTreeMap<TaggedKey, (OptimizedDeltaState, usize, SetPre)> = BTreeMap::new();

	for (idx, delta) in deltas.into_iter().enumerate() {
		match delta {
			Delta::Set {
				key,
				bytes,
				pre,
			} => {
				let entry = key_states.entry(key);
				match entry {
					Entry::Occupied(mut occ) => {
						let (state, _, known) = occ.get_mut();
						match state {
							OptimizedDeltaState::Set {
								bytes: old_bytes,
								..
							} => {
								*old_bytes = bytes;
							}
							OptimizedDeltaState::Remove {
								..
							} => {
								*state = OptimizedDeltaState::Set {
									bytes,
									pre: SetPre::Unknown,
								};
							}
							OptimizedDeltaState::Cancelled => {
								*state = OptimizedDeltaState::Set {
									bytes,
									pre: known.clone(),
								};
							}
						}
					}
					Entry::Vacant(vac) => {
						vac.insert((
							OptimizedDeltaState::Set {
								bytes,
								pre: pre.clone(),
							},
							idx,
							pre,
						));
					}
				}
			}
			Delta::Remove {
				key,
				announce,
			} => {
				let committed_pre = committed.get(&key);
				let entry = key_states.entry(key);
				match entry {
					Entry::Occupied(mut occ) => {
						let (state, _, known) = occ.get_mut();
						match state {
							OptimizedDeltaState::Set {
								..
							} => {
								let removed = match known {
									SetPre::Absent => None,
									SetPre::Present(pre) => {
										Some(with_pre(announce, pre.clone()))
									}
									SetPre::Unknown => committed_pre.map(|pre| {
										with_pre(announce, pre.clone())
									}),
								};
								*state = match removed {
									Some(announce) => OptimizedDeltaState::Remove {
										announce,
									},
									None => OptimizedDeltaState::Cancelled,
								};
							}
							OptimizedDeltaState::Remove {
								..
							} => {}
							OptimizedDeltaState::Cancelled => {
								*state = OptimizedDeltaState::Remove {
									announce,
								};
							}
						}
					}
					Entry::Vacant(vac) => {
						vac.insert((
							OptimizedDeltaState::Remove {
								announce,
							},
							idx,
							SetPre::Unknown,
						));
					}
				}
			}
		}
	}

	let mut result: Vec<(usize, Delta)> = Vec::new();

	for (key, (state, idx, _)) in key_states {
		match state {
			OptimizedDeltaState::Set {
				bytes,
				pre,
			} => {
				result.push((
					idx,
					Delta::Set {
						key,
						bytes,
						pre,
					},
				));
			}
			OptimizedDeltaState::Remove {
				announce,
			} => {
				result.push((
					idx,
					Delta::Remove {
						key,
						announce,
					},
				));
			}
			OptimizedDeltaState::Cancelled => {}
		}
	}

	result.sort_by_key(|(idx, _)| *idx);

	result.into_iter().map(|(_, delta)| delta).collect()
}

pub fn raw_layers(
	log: &[DeltaEntry],
	marks: &[(SourceVersion, usize)],
	skipped: &BTreeSet<TaggedKey>,
) -> Vec<CommitLayer> {
	let mut distinct: Vec<(SourceVersion, usize)> = Vec::with_capacity(marks.len());
	for mark in marks {
		if distinct.last().is_none_or(|(source, _)| *source != mark.0) {
			distinct.push(*mark);
		}
	}
	let marks = distinct.as_slice();
	if marks.len() < 2 {
		return Vec::new();
	}
	marks.iter()
		.enumerate()
		.map(|(index, (source, start))| {
			let start = if index == 0 {
				0
			} else {
				*start
			};
			let end = marks.get(index + 1).map_or(log.len(), |(_, next)| *next);
			let mut slot: BTreeMap<&TaggedKey, usize> = BTreeMap::new();
			let mut deltas: Vec<Delta> = Vec::new();
			for delta in log[start..end]
				.iter()
				.map(|entry| &entry.delta)
				.filter(|delta| !skipped.contains(delta.key()))
			{
				match slot.get(delta.key()) {
					Some(&at) => deltas[at] = delta.clone(),
					None => {
						slot.insert(delta.key(), deltas.len());
						deltas.push(delta.clone());
					}
				}
			}
			CommitLayer {
				source: *source,
				deltas,
			}
		})
		.collect()
}

pub fn finalize_layers(raw: &[CommitLayer], resolved: &[Delta]) -> Vec<CommitLayer> {
	if raw.len() < 2 {
		return Vec::new();
	}
	let mut current: BTreeMap<TaggedKey, Option<EncodedBytes>> =
		resolved.iter().map(|delta| (delta.key().clone(), committed_pre(delta))).collect();
	raw.iter()
		.map(|layer| CommitLayer {
			source: layer.source,
			deltas: layer
				.deltas
				.iter()
				.filter_map(|delta| {
					let before = current.get(delta.key()).cloned().flatten();
					match delta {
						Delta::Set {
							key,
							bytes,
							..
						} => {
							current.insert(key.clone(), Some(bytes.clone()));
							Some(Delta::Set {
								key: key.clone(),
								bytes: bytes.clone(),
								pre: before.map_or(SetPre::Absent, SetPre::Present),
							})
						}
						Delta::Remove {
							key,
							announce,
						} => {
							current.insert(key.clone(), None);
							before.map(|pre| Delta::Remove {
								key: key.clone(),
								announce: with_pre(announce.clone(), pre),
							})
						}
					}
				})
				.collect(),
		})
		.collect()
}

pub fn persistent_layers(layers: &[CommitLayer], persistent: impl Fn(&TaggedKey) -> bool) -> Vec<CommitLayer> {
	layers.iter()
		.map(|layer| CommitLayer {
			source: layer.source,
			deltas: layer.deltas.iter().filter(|delta| persistent(delta.key())).cloned().collect(),
		})
		.collect()
}

fn committed_pre(delta: &Delta) -> Option<EncodedBytes> {
	match delta {
		Delta::Set {
			pre: SetPre::Present(pre),
			..
		} => Some(pre.clone()),
		Delta::Set {
			pre: SetPre::Absent,
			..
		} => None,
		Delta::Set {
			key,
			pre: SetPre::Unknown,
			..
		} => panic!("a layered commit met an unresolved pre for key {key:?}"),
		Delta::Remove {
			announce,
			..
		} => announce.pre().cloned(),
	}
}

#[cfg(test)]
pub mod tests;
