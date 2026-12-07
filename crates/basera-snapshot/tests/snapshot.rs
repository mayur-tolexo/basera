#![cfg(unix)]
#![allow(clippy::unwrap_used, clippy::expect_used)]
use basera_snapshot::*;
use std::io::Write;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::Path;

fn write(p: &Path, s: &str) {
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, s).unwrap();
}

#[test]
fn pack_unpack_round_trip_keeps_files_modes_and_inner_symlinks() {
    let src = tempfile::tempdir().unwrap();
    let ws = src.path().join("ws");
    write(&ws.join("a/b.txt"), "hello");
    std::fs::set_permissions(ws.join("a/b.txt"), std::fs::Permissions::from_mode(0o750)).unwrap();
    symlink("b.txt", ws.join("a/link")).unwrap();
    std::fs::create_dir_all(ws.join("empty")).unwrap();
    let ck = src.path().join("ck");
    write(&ck.join("pages.img"), "memory");
    let out = src.path().join("snap.tar");
    let n = pack(&[("workspace", &ws), ("checkpoint", &ck)], &out).unwrap();
    assert!(n > 0);

    let dst = tempfile::tempdir().unwrap();
    unpack(&out, dst.path()).unwrap();
    assert_eq!(
        std::fs::read_to_string(dst.path().join("workspace/a/b.txt")).unwrap(),
        "hello"
    );
    let mode = std::fs::metadata(dst.path().join("workspace/a/b.txt"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o750);
    assert_eq!(
        std::fs::read_link(dst.path().join("workspace/a/link")).unwrap(),
        Path::new("b.txt")
    );
    assert!(dst.path().join("workspace/empty").is_dir());
    assert_eq!(
        std::fs::read_to_string(dst.path().join("checkpoint/pages.img")).unwrap(),
        "memory"
    );
}

/// A tar with one entry whose name is written raw, bypassing the tar crate's path checks.
fn raw_tar(entries: &[(&str, tar::EntryType, &str, &str)]) -> tempfile::NamedTempFile {
    let mut f = tempfile::NamedTempFile::new().unwrap();
    {
        let mut b = tar::Builder::new(f.as_file_mut());
        for (name, kind, link, data) in entries {
            let mut h = tar::Header::new_gnu();
            {
                let gnu = h.as_gnu_mut().unwrap();
                gnu.name = [0; 100];
                gnu.name[..name.len()].copy_from_slice(name.as_bytes());
                gnu.linkname = [0; 100];
                gnu.linkname[..link.len()].copy_from_slice(link.as_bytes());
            }
            h.set_entry_type(*kind);
            h.set_mode(0o644);
            h.set_size(data.len() as u64);
            h.set_cksum();
            b.append(&h, data.as_bytes()).unwrap();
        }
        b.finish().unwrap();
    }
    f.as_file_mut().flush().unwrap();
    f
}

#[test]
fn unpack_refuses_escapes() {
    use tar::EntryType::*;
    let cases: Vec<Vec<(&str, tar::EntryType, &str, &str)>> = vec![
        vec![("workspace/../../escaped", Regular, "", "x")],
        vec![("/tmp/escaped-absolute", Regular, "", "x")],
        vec![
            ("workspace/out", Symlink, "/", ""),
            ("workspace/out/tmp/escaped", Regular, "", "x"),
        ],
        vec![
            ("workspace/out", Symlink, "../..", ""),
            ("workspace/out/escaped", Regular, "", "x"),
        ],
        vec![("workspace/pw", Link, "/etc/passwd", "")],
        vec![("workspace/dev", Char, "", "")],
    ];
    for (i, entries) in cases.iter().enumerate() {
        let parent = tempfile::tempdir().unwrap();
        let target = parent.path().join("target");
        std::fs::create_dir_all(&target).unwrap();
        let t = raw_tar(entries);
        assert!(
            unpack(t.path(), &target).is_err(),
            "case {i} must be refused"
        );
        assert!(
            !parent.path().join("escaped").exists(),
            "case {i} wrote outside"
        );
        assert!(!Path::new("/tmp/escaped-absolute").exists());
    }
}

#[tokio::test]
async fn local_round_trip() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalStore::new(root.path());
    let src = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(src.path(), b"snapshot bytes").unwrap();
    let key = SnapshotKey {
        tenant: "acme".into(),
        name: "a".into(),
        epoch: 3,
        seq: 1,
        named: None,
    };
    let r = store.put(&key, src.path()).await.unwrap();
    let out = tempfile::tempdir().unwrap();
    let dst = out.path().join("got.tar");
    store.get(&r, &dst).await.unwrap();
    assert_eq!(std::fs::read(&dst).unwrap(), b"snapshot bytes");
    store.delete(&r).await.unwrap();
    assert!(store.get(&r, &dst).await.is_err());
    // A reference from another store, or one that climbs out of the root, is refused.
    assert!(
        store
            .get(&SnapshotRef("local:../../etc/passwd".into()), &dst)
            .await
            .is_err()
    );
    assert!(
        store
            .get(&SnapshotRef("s3://b/k".into()), &dst)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn s3_round_trip_and_multipart() {
    // BASERA_TEST_S3=http://127.0.0.1:9000 (any S3-compatible server) with a "basera-test" bucket;
    // credentials from BASERA_TEST_S3_KEY / BASERA_TEST_S3_SECRET.
    let Ok(endpoint) = std::env::var("BASERA_TEST_S3") else {
        return eprintln!("BASERA_TEST_S3 unset: skipped");
    };
    let store = S3Store::new(S3Config {
        endpoint,
        region: "us-east-1".into(),
        bucket: "basera-test".into(),
        prefix: "t/".into(),
        access_key: std::env::var("BASERA_TEST_S3_KEY").unwrap_or_default(),
        secret_key: std::env::var("BASERA_TEST_S3_SECRET").unwrap_or_default(),
        path_style: true,
    })
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    for (size, epoch) in [(1024usize, 1i64), (80 << 20, 2)] {
        let src = dir.path().join(format!("in-{epoch}"));
        let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
        std::fs::write(&src, &data).unwrap();
        let key = SnapshotKey {
            tenant: "acme".into(),
            name: "a".into(),
            epoch,
            seq: 1,
            named: None,
        };
        let r = store.put(&key, &src).await.unwrap();
        let dst = dir.path().join(format!("out-{epoch}"));
        store.get(&r, &dst).await.unwrap();
        assert_eq!(std::fs::read(&dst).unwrap(), data, "size {size}");
        store.delete(&r).await.unwrap();
    }
}

#[tokio::test]
async fn s3_lists_every_page_under_a_prefix() {
    let Ok(endpoint) = std::env::var("BASERA_TEST_S3") else {
        return eprintln!("BASERA_TEST_S3 unset: skipped");
    };
    let store = S3Store::new(S3Config {
        endpoint,
        region: "us-east-1".into(),
        bucket: "basera-test".into(),
        prefix: format!("list-{}/", std::process::id()),
        access_key: std::env::var("BASERA_TEST_S3_KEY").unwrap_or_default(),
        secret_key: std::env::var("BASERA_TEST_S3_SECRET").unwrap_or_default(),
        path_style: true,
    })
    .unwrap()
    .with_page_size(2);
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("in");
    std::fs::write(&src, b"x").unwrap();
    let mut want = Vec::new();
    for (tenant, n) in [("acme", 5u64), ("other", 1)] {
        for seq in 0..n {
            let k = SnapshotKey {
                tenant: tenant.into(),
                name: format!("a{seq}"),
                epoch: 0,
                seq: 0,
                named: None,
            };
            let r = store.put(&k, &src).await.unwrap();
            if tenant == "acme" {
                want.push(r);
            }
        }
    }
    let mut got = store.list("tenants/acme/").await.unwrap().unwrap();
    got.sort_by(|a, b| a.0.cmp(&b.0));
    want.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        got, want,
        "five objects over three pages, none from another tenant"
    );
    for r in store.list("tenants/").await.unwrap().unwrap() {
        store.delete(&r).await.unwrap();
    }
    assert!(store.list("tenants/").await.unwrap().unwrap().is_empty());
}

fn key(seq: u64) -> SnapshotKey {
    SnapshotKey {
        tenant: "acme".into(),
        name: "a".into(),
        epoch: 3,
        seq,
        named: None,
    }
}

#[test]
fn keys_are_tenant_scoped() {
    assert_eq!(key(7).path(), "tenants/acme/a/3-7.tar");
}

#[test]
fn pack_never_follows_a_symlinked_part() {
    let src = tempfile::tempdir().unwrap();
    let outside = src.path().join("outside");
    write(&outside.join("secret"), "host secret");
    let ws = src.path().join("ws");
    symlink(&outside, &ws).unwrap();
    let out = src.path().join("snap.tar");
    assert!(matches!(
        pack(&[("workspace", &ws)], &out),
        Err(SnapshotError::Refused(_))
    ));
    let bytes = std::fs::read(&out).unwrap_or_default();
    assert!(
        !bytes.windows(11).any(|w| w == b"host secret"),
        "a symlinked workspace must not be followed"
    );
}

#[test]
fn pack_stores_inner_symlinks_as_links() {
    let src = tempfile::tempdir().unwrap();
    let outside = src.path().join("outside");
    write(&outside.join("secret"), "host secret");
    let ws = src.path().join("ws");
    write(&ws.join("f"), "ok");
    symlink(&outside, ws.join("dir-link")).unwrap();
    symlink(outside.join("secret"), ws.join("file-link")).unwrap();
    let out = src.path().join("snap.tar");
    pack(&[("workspace", &ws)], &out).unwrap();
    let bytes = std::fs::read(&out).unwrap();
    assert!(!bytes.windows(11).any(|w| w == b"host secret"));
    let mut a = tar::Archive::new(std::fs::File::open(&out).unwrap());
    let mut links = 0;
    for e in a.entries().unwrap() {
        let e = e.unwrap();
        if e.header().entry_type() == tar::EntryType::Symlink {
            links += 1;
        }
    }
    assert_eq!(links, 2);
}

#[tokio::test]
async fn local_presigned_urls_round_trip() {
    let root = tempfile::tempdir().unwrap();
    let store = LocalStore::new(root.path()).with_signing(b"k".repeat(32));
    let r = store.ref_for(&key(1));
    assert_eq!(r.0, "local:tenants/acme/a/3-1.tar");
    let put = store
        .presign_put(&key(1), std::time::Duration::from_secs(60))
        .unwrap();
    let token = put
        .strip_prefix("/cluster/v1/blobs/")
        .expect("a router blob URL");
    let path = store.blob(token, BlobMethod::Put).unwrap();
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"bytes").unwrap();
    let get = store
        .presign_get(&r, std::time::Duration::from_secs(60))
        .unwrap();
    let token = get.strip_prefix("/cluster/v1/blobs/").unwrap();
    assert_eq!(
        std::fs::read(store.blob(token, BlobMethod::Get).unwrap()).unwrap(),
        b"bytes"
    );
    // A GET token can't write, a tampered token is refused, an expired one too.
    assert!(store.blob(token, BlobMethod::Put).is_err());
    let mut bad = token.to_owned();
    bad.replace_range(bad.len() - 1.., if bad.ends_with('0') { "1" } else { "0" });
    assert!(store.blob(&bad, BlobMethod::Get).is_err());
    let old = store.presign_get(&r, std::time::Duration::ZERO).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    assert!(
        store
            .blob(
                old.strip_prefix("/cluster/v1/blobs/").unwrap(),
                BlobMethod::Get
            )
            .is_err()
    );
    // Without a signing key a local store presigns nothing.
    assert!(
        LocalStore::new(root.path())
            .presign_put(&key(1), std::time::Duration::from_secs(1))
            .is_err()
    );
}

#[tokio::test]
async fn s3_presigned_put_then_get() {
    let Ok(endpoint) = std::env::var("BASERA_TEST_S3") else {
        return eprintln!("BASERA_TEST_S3 unset: skipped");
    };
    let store = S3Store::new(S3Config {
        endpoint,
        region: "us-east-1".into(),
        bucket: "basera-test".into(),
        prefix: "p/".into(),
        access_key: std::env::var("BASERA_TEST_S3_KEY").unwrap_or_default(),
        secret_key: std::env::var("BASERA_TEST_S3_SECRET").unwrap_or_default(),
        path_style: true,
    })
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("in");
    std::fs::write(&src, vec![7u8; 300_000]).unwrap();
    let ttl = std::time::Duration::from_secs(60);
    let http = presigned::client();
    presigned::put_file(&http, &store.presign_put(&key(9), ttl).unwrap(), &src)
        .await
        .unwrap();
    let r = store.ref_for(&key(9));
    let dst = dir.path().join("out");
    presigned::get_file(&http, &store.presign_get(&r, ttl).unwrap(), &dst)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&dst).unwrap(), vec![7u8; 300_000]);
    store.delete(&r).await.unwrap();
    assert!(
        presigned::get_file(&http, &store.presign_get(&r, ttl).unwrap(), &dst)
            .await
            .is_err()
    );
}

#[test]
fn reads_one_file_out_of_a_snapshot() {
    let src = tempfile::tempdir().unwrap();
    write(&src.path().join("rec/manifest.json"), "{\"v\":1}");
    write(&src.path().join("ws/big"), &"x".repeat(4096));
    let out = src.path().join("snap.tar");
    basera_snapshot::pack(
        &[
            ("basera", &src.path().join("rec")),
            ("workspace", &src.path().join("ws")),
        ],
        &out,
    )
    .unwrap();
    let got = basera_snapshot::read_file(&out, "basera/manifest.json", 1024).unwrap();
    assert_eq!(got.as_deref(), Some(&b"{\"v\":1}"[..]));
    assert!(
        basera_snapshot::read_file(&out, "basera/missing", 1024)
            .unwrap()
            .is_none()
    );
    assert!(
        basera_snapshot::read_file(&out, "workspace/big", 1024).is_err(),
        "over the cap"
    );
}

/// A store that takes the connection and never answers fails the call instead of hanging it.
#[tokio::test]
async fn a_stalled_s3_store_fails_instead_of_hanging() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((s, _)) = listener.accept().await {
            held.push(s);
        }
    });
    let store = S3Store::new(S3Config {
        endpoint: format!("http://{addr}"),
        region: "us-east-1".into(),
        bucket: "b".into(),
        prefix: String::new(),
        access_key: "k".into(),
        secret_key: "s".into(),
        path_style: true,
    })
    .unwrap()
    .with_read_timeout(std::time::Duration::from_millis(300));
    let got = tokio::time::timeout(std::time::Duration::from_secs(10), store.list("x")).await;
    assert!(matches!(got, Ok(Err(_))), "{got:?}");
}
