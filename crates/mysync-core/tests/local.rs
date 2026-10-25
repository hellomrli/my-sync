use mysync_core::local::LocalRoot;

#[test]
fn reads_do_not_create_missing_ancestors() {
    let temp = tempfile::tempdir().unwrap();
    let root = LocalRoot::open_existing(temp.path()).unwrap();
    assert!(root.open_file("absent/child").unwrap().is_none());
    assert!(!temp.path().join("absent").exists());
    assert!(LocalRoot::open_existing(&temp.path().join("unavailable")).is_err());
    assert!(!temp.path().join("unavailable").exists());
}

#[cfg(unix)]
#[test]
fn scoped_enumeration_survives_root_path_replacement() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("root");
    std::fs::create_dir(&path).unwrap();
    std::fs::write(path.join("original"), b"data").unwrap();
    let root = LocalRoot::open_existing(&path).unwrap();
    std::fs::rename(&path, temp.path().join("moved")).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert_eq!(root.entries("").unwrap()[0].name, "original");
}

#[cfg(unix)]
#[test]
fn symlink_parents_and_targets_are_never_followed() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join("real")).unwrap();
    std::fs::write(temp.path().join("real/file"), b"keep").unwrap();
    std::os::unix::fs::symlink("real", temp.path().join("link")).unwrap();
    std::os::unix::fs::symlink("real/file", temp.path().join("file")).unwrap();
    let root = LocalRoot::open_existing(temp.path()).unwrap();
    assert!(root.open_file("link/file").is_err());
    assert!(root.open_file("file").is_err());
    assert!(root.entries("").is_err());
    assert!(root.create_dir("link/subdir").is_err());
    assert!(LocalRoot::open_existing(&temp.path().join("link")).is_err());
    assert_eq!(
        std::fs::read(temp.path().join("real/file")).unwrap(),
        b"keep"
    );
}
