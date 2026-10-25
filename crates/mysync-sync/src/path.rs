use crate::{Error, Result};
use std::collections::BTreeMap;
use unicode_normalization::UnicodeNormalization;

pub fn portable(path: &str) -> Result<()> {
    Ok(mysync_core::path::portable_relative(path)?)
}

pub fn collision_check<'a>(paths: impl IntoIterator<Item = (&'a str, bool)>) -> Result<()> {
    let mut names = BTreeMap::<String, (String, bool)>::new();
    for (name, directory) in paths {
        portable(name)?;
        let key = name.nfc().flat_map(char::to_lowercase).collect::<String>();
        if let Some((old, old_directory)) = names.get(&key) {
            if old != name || *old_directory != directory {
                return Err(Error::Other(format!(
                    "Path/type collision: {old} and {name}"
                )));
            }
        }
        names.insert(key, (name.into(), directory));
    }
    for (key, (_, directory)) in &names {
        if !directory
            && names
                .range(format!("{key}/")..)
                .next()
                .is_some_and(|(p, _)| p.starts_with(&format!("{key}/")))
        {
            return Err(Error::Other(format!("File/directory collision: {key}")));
        }
    }
    Ok(())
}
