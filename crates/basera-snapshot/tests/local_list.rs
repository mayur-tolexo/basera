#![allow(clippy::unwrap_used)]
use basera_snapshot::{LocalStore, SnapshotKey, SnapshotRef, SnapshotStore, parse_credentials};

fn key(tenant: &str, name: &str) -> SnapshotKey {
    SnapshotKey {
        tenant: tenant.into(),
        name: name.into(),
        epoch: 0,
        seq: 0,
        named: None,
    }
}

#[test]
fn credentials_parse() {
    let (a, s) = parse_credentials("access_key = AK\nsecret_key = \"SK\"\n").unwrap();
    assert_eq!((a.as_str(), s.as_str()), ("AK", "SK"));
    assert!(parse_credentials("access_key = AK\n").is_err());
}

#[tokio::test]
async fn a_local_store_lists_what_it_holds_under_a_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalStore::new(dir.path());
    let tar = dir.path().join("x.tar");
    std::fs::write(&tar, b"x").unwrap();
    store.put(&key("me", "u1"), &tar).await.unwrap();
    store.put(&key("me", "u2"), &tar).await.unwrap();
    store.put(&key("other", "u3"), &tar).await.unwrap();
    let mut all = store.list("tenants/me/").await.unwrap().unwrap();
    all.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        all,
        vec![
            store.ref_for(&key("me", "u1")),
            store.ref_for(&key("me", "u2"))
        ]
    );
    assert_eq!(store.list("tenants/").await.unwrap().unwrap().len(), 3);
    assert!(
        store
            .list("tenants/none/")
            .await
            .unwrap()
            .unwrap()
            .is_empty()
    );
    // An upload in progress is not a snapshot.
    std::fs::write(dir.path().join("tenants/me/u1/1-0.tar.partial"), b"x").unwrap();
    assert_eq!(store.list("tenants/me/").await.unwrap().unwrap().len(), 2);
    assert!(store.list("../").await.is_err());
    let _ = SnapshotRef(String::new());
}

#[tokio::test]
async fn named_snapshots_live_apart_from_suspend_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalStore::new(dir.path());
    let tar = dir.path().join("x.tar");
    std::fs::write(&tar, b"x").unwrap();
    let named = SnapshotKey::named("me", "u1", "before-upgrade");
    assert_eq!(named.path(), "named/me/u1/before-upgrade.tar");
    store.put(&key("me", "u1"), &tar).await.unwrap();
    store.put(&named, &tar).await.unwrap();
    assert_eq!(store.list("tenants/").await.unwrap().unwrap().len(), 1);
    assert_eq!(
        store.list("named/me/u1/").await.unwrap().unwrap(),
        vec![store.ref_for(&named)]
    );
}
