use mysync_core::{secret::FileSecretStore, Secret, SecretStore};
use std::sync::Arc;

#[test]
fn independently_opened_stores_reload_and_preserve_rotated_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("secrets.json");
    let first = Arc::new(FileSecretStore::open(&path).unwrap());
    let second = Arc::new(FileSecretStore::open(&path).unwrap());
    let mut initial = Secret::new();
    initial.set("refresh_token", "old");
    initial.set("client_id", "client");
    first.set("drive", &initial).unwrap();
    let a = first.clone();
    let b = second.clone();
    let rotate = std::thread::spawn(move || {
        for _ in 0..20 {
            let mut patch = Secret::new();
            patch.set("refresh_token", "rotated");
            a.patch("drive", &patch).unwrap();
        }
    });
    let add = std::thread::spawn(move || {
        for n in 0..20 {
            let mut secret = Secret::new();
            secret.set("token", n.to_string());
            b.set(&format!("other-{n}"), &secret).unwrap();
        }
    });
    rotate.join().unwrap();
    add.join().unwrap();
    let latest = second.get("drive").unwrap().unwrap();
    assert_eq!(latest.get("refresh_token"), Some("rotated"));
    assert_eq!(latest.get("client_id"), Some("client"));
    assert_eq!(
        first.get("other-19").unwrap().unwrap().get("token"),
        Some("19")
    );
    assert!(!format!("{latest:?}").contains("rotated"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}
