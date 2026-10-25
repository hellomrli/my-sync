//! Capability-scoped publication: untrusted relative names cannot escape a root.

use crate::{path::safe_relative, Error, Result};
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::fs::{Dir, OpenOptions};
use std::path::Path;

pub struct LocalRoot {
    dir: Dir,
}

pub struct LocalEntry {
    pub name: String,
    pub is_dir: bool,
}

impl LocalRoot {
    pub fn open(path: &Path) -> Result<Self> {
        std::fs::create_dir_all(path)?;
        Self::open_existing(path)
    }

    pub fn open_existing(path: &Path) -> Result<Self> {
        let dir = if let Some(name) = path.file_name() {
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            Dir::open_ambient_dir(parent, cap_std::ambient_authority())?.open_dir_nofollow(name)?
        } else {
            Dir::open_ambient_dir(path, cap_std::ambient_authority())?
        };
        Ok(Self { dir })
    }

    /// Enumerate the opened root, not an ambient path that may have been replaced.
    /// Symlinks and special files cannot contribute to a complete sync scan.
    pub fn entries(&self, relative: &str) -> Result<Vec<LocalEntry>> {
        let mut dir = self.dir.try_clone()?;
        if !relative.is_empty() {
            crate::path::portable_relative(relative)?;
            for part in relative.split('/') {
                dir = dir.open_dir_nofollow(part)?;
            }
        }
        let mut entries = Vec::new();
        for entry in dir.entries()? {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| Error::Other("Filename is not UTF-8".into()))?;
            let kind = entry.file_type()?;
            if !kind.is_dir() && !kind.is_file() {
                return Err(Error::Other(format!(
                    "Symlink or special file in scan: {relative}/{name}"
                )));
            }
            entries.push(LocalEntry {
                name,
                is_dir: kind.is_dir(),
            });
        }
        Ok(entries)
    }

    fn directory(&self, relative: &str) -> Result<Dir> {
        let mut dir = self.dir.try_clone()?;
        for component in relative.split('/').filter(|c| !c.is_empty()) {
            match dir.symlink_metadata(component) {
                Ok(m) if m.file_type().is_symlink() || !m.is_dir() => {
                    return Err(Error::Other(format!("Unsafe directory: {component}")));
                }
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    match dir.create_dir(component) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                        Err(e) => return Err(e.into()),
                    }
                }
                Err(e) => return Err(e.into()),
            }
            // Resolution remains beneath the opened directory even if a path is
            // replaced between metadata and open; ambient paths are never reused.
            dir = dir.open_dir_nofollow(component)?;
        }
        Ok(dir)
    }

    pub fn create_dir(&self, relative: &str) -> Result<()> {
        crate::path::portable_relative(relative)?;
        self.directory(&safe_relative(relative)?)?;
        Ok(())
    }

    fn parent(&self, relative: &str) -> Result<(Dir, String)> {
        crate::path::portable_relative(relative)?;
        let safe = safe_relative(relative)?;
        let (parent, name) = safe.rsplit_once('/').unwrap_or(("", &safe));
        Ok((self.directory(parent)?, name.into()))
    }

    pub fn exists(&self, relative: &str) -> Result<bool> {
        let (parent, name) = self.parent(relative)?;
        match parent.symlink_metadata(&name) {
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                Err(Error::Other(format!("Unsafe target: {relative}")))
            }
            Ok(_) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub fn open_file(&self, relative: &str) -> Result<Option<std::fs::File>> {
        crate::path::portable_relative(relative)?;
        let safe = safe_relative(relative)?;
        let (directory, name) = safe.rsplit_once('/').unwrap_or(("", &safe));
        let mut parent = self.dir.try_clone()?;
        for part in directory.split('/').filter(|s| !s.is_empty()) {
            match parent.symlink_metadata(part) {
                Ok(m) if m.file_type().is_symlink() || !m.is_dir() => {
                    return Err(Error::Other("Unsafe file parent".into()))
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(e.into()),
                _ => {}
            }
            parent = parent.open_dir_nofollow(part)?;
        }
        match parent.symlink_metadata(name) {
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                return Err(Error::Other(format!("Unsafe file: {relative}")))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
            _ => {}
        }
        let file = parent
            .open_with(
                name,
                OpenOptions::new().read(true).follow(FollowSymlinks::No),
            )?
            .into_std();
        if !file.metadata()?.is_file() {
            return Err(Error::Other(format!("Unsafe file: {relative}")));
        }
        Ok(Some(file))
    }

    /// Generated archive destinations are unique. Never overwrite an archive.
    pub fn archive(&self, relative: &str, archive: &str) -> Result<()> {
        let (parent, name) = self.parent(relative)?;
        let (target, target_name) = self.parent(archive)?;
        if target.symlink_metadata(&target_name).is_ok() {
            return Err(Error::Other("Archive already exists".into()));
        }
        parent.rename(&name, &target, &target_name)?;
        #[cfg(unix)]
        {
            parent.open(".")?.sync_all()?;
            target.open(".")?.sync_all()?;
        }
        Ok(())
    }

    /// Copy verified bytes to the destination filesystem, then publish atomically.
    /// No-clobber uses an atomic hard link; unsupported filesystems fail closed.
    pub fn publish(&self, relative: &str, source: &Path, overwrite: bool) -> Result<bool> {
        let (parent, name) = self.parent(relative)?;
        match parent.symlink_metadata(&name) {
            Ok(m) if m.file_type().is_symlink() || !m.is_file() => {
                return Err(Error::Other(format!("Unsafe target: {relative}")));
            }
            Ok(_) if !overwrite => return Ok(false),
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        let temporary = format!(".mysync-{}.part", ulid::Ulid::new());
        let result = (|| -> Result<bool> {
            let mut output =
                parent.open_with(&temporary, OpenOptions::new().write(true).create_new(true))?;
            let mut input = std::fs::File::open(source)?;
            std::io::copy(&mut input, &mut output)?;
            let output = output.into_std();
            if let Ok(modified) = input.metadata()?.modified() {
                output.set_times(std::fs::FileTimes::new().set_modified(modified))?;
            }
            output.sync_all()?;
            drop(output);
            if overwrite {
                parent.rename(&temporary, &parent, &name)?;
            } else {
                match parent.hard_link(&temporary, &parent, &name) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(false),
                    Err(e) => return Err(e.into()),
                }
                parent.remove_file(&temporary)?;
            }
            #[cfg(unix)]
            parent.open(".")?.sync_all()?;
            Ok(true)
        })();
        let _ = parent.remove_file(&temporary);
        result
    }
}
