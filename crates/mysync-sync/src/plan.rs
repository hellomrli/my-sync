use crate::{model::*, path::collision_check, Error, Result};
use chrono::Utc;
use mysync_core::sync::{SyncMode, SyncTask};
use std::collections::BTreeSet;

pub fn plan(task: &SyncTask, baseline: &Baseline, left: &Tree, right: &Tree) -> Result<Journal> {
    if baseline.schema != 1 || baseline.task_id != task.id {
        return Err(Error::Other("Baseline identity mismatch".into()));
    }
    collision_check(
        left.files
            .keys()
            .chain(right.files.keys())
            .map(|p| (p.as_str(), false))
            .chain(
                left.dirs
                    .iter()
                    .chain(&right.dirs)
                    .map(|p| (p.as_str(), true)),
            ),
    )?;
    let mut a = left.clone();
    let mut b = right.clone();
    let mut conflicts = Vec::new();
    let names: BTreeSet<_> = left
        .files
        .keys()
        .chain(right.files.keys())
        .chain(baseline.states.keys())
        .cloned()
        .collect();
    for path in names {
        let l = left.files.get(&path);
        let r = right.files.get(&path);
        let old = baseline.states.get(&path).cloned().unwrap_or_default();
        if l == r {
            continue;
        }
        if task.mode != SyncMode::Bidirectional {
            if let Some(l) = l {
                b.files.insert(path, l.clone());
            } else if task.mode == SyncMode::Mirror {
                b.files.remove(&path);
            }
            continue;
        }
        let lc = l != old.left.as_ref();
        let rc = r != old.right.as_ref();
        let desired = match (lc, rc) {
            (true, false) => l,
            (false, true) => r,
            _ => {
                conflicts.push(path.clone());
                if let (Some(l), Some(r)) = (l, r) {
                    let name_hash = mysync_core::hash::blake3_hex(path.as_bytes());
                    let conflict = format!("_mysync_conflicts/{}/{}", &name_hash[..16], r.hash);
                    for tree in [&mut a, &mut b] {
                        if tree
                            .files
                            .get(&conflict)
                            .is_some_and(|existing| existing != r)
                        {
                            return Err(Error::Other(
                                "Conflict preservation path is occupied".into(),
                            ));
                        }
                        tree.files.insert(conflict.clone(), r.clone());
                    }
                    Some(l)
                } else {
                    l.or(r)
                } // An edit wins over a concurrent deletion.
            }
        };
        for tree in [&mut a, &mut b] {
            if let Some(revision) = desired {
                tree.files.insert(path.clone(), revision.clone());
            } else {
                tree.files.remove(&path);
            }
        }
    }
    let mut directories = left.dirs.clone();
    if task.mode == SyncMode::Bidirectional {
        directories.extend(right.dirs.iter().cloned());
    }
    b.dirs.extend(directories.iter().cloned());
    if task.mode == SyncMode::Bidirectional {
        a.dirs.extend(directories);
    }
    collision_check(
        a.files
            .keys()
            .chain(b.files.keys())
            .map(|p| (p.as_str(), false))
            .chain(a.dirs.iter().chain(&b.dirs).map(|p| (p.as_str(), true))),
    )?;
    let mut operations = Vec::new();
    // Preserve conflict copies before replacing either original.
    for (side, before, after) in [(Side::Left, left, &a), (Side::Right, right, &b)] {
        let paths: BTreeSet<_> = before
            .files
            .keys()
            .chain(after.files.keys())
            .cloned()
            .collect();
        for path in paths {
            if before.files.get(&path) != after.files.get(&path) {
                operations.push(Operation {
                    id: ulid::Ulid::new().to_string(),
                    side,
                    before: before.files.get(&path).cloned(),
                    after: after.files.get(&path).cloned(),
                    path,
                });
            }
        }
    }
    operations.sort_by_key(|op| !op.path.starts_with("_mysync_conflicts/"));
    let mut next = Baseline::empty(&task.id);
    for path in a
        .files
        .keys()
        .chain(b.files.keys())
        .chain(baseline.states.keys())
    {
        let left = a.files.get(path).cloned();
        let right = b.files.get(path).cloned();
        let tombstone = if left.is_none() && right.is_none() {
            let old = baseline.states.get(path);
            old.and_then(|s| s.tombstone.clone()).or_else(|| {
                Some(Tombstone {
                    at: Utc::now(),
                    previous: old.and_then(|s| s.left.clone().or_else(|| s.right.clone())),
                })
            })
        } else {
            None
        };
        next.states.insert(
            path.clone(),
            PathState {
                left,
                right,
                tombstone,
            },
        );
    }
    Ok(Journal {
        schema: 1,
        task_id: task.id.clone(),
        task_fingerprint: fingerprint(task)?,
        operations,
        next: 0,
        dirs_left: a.dirs,
        dirs_right: b.dirs,
        baseline: next,
        conflicts,
    })
}

pub fn fingerprint(task: &SyncTask) -> Result<String> {
    // Runtime configuration is immutable while a journal is pending.
    Ok(mysync_core::hash::blake3_hex(&serde_json::to_vec(task)?))
}
