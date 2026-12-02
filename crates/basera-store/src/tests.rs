use super::*;
use serde_json::json;
use std::sync::Arc;

const G: &str = "basera.dev";
const AV: &str = "basera.dev/v1alpha1";

fn key<'a>(tenant: &'a str, name: &'a str) -> Key<'a> {
    Key {
        tenant,
        group: G,
        kind: "Agent",
        name,
    }
}

fn apply(s: &Store, k: Key<'_>, spec: Value, rv: Option<i64>) -> Result<(Object, Outcome)> {
    s.apply(Apply {
        key: k,
        api_version: AV,
        spec: &spec,
        labels: &BTreeMap::new(),
        initial_status: json!({"phase": "Created"}),
        expected_rv: rv,
        principal: "test",
        uid: None,
    })
}

#[test]
fn create_update_unchanged() {
    let s = Store::open_in_memory().unwrap();
    let (a, o) = apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    assert_eq!(o, Outcome::Created);
    assert_eq!(a.metadata.generation, Some(1));
    assert_eq!(a.metadata.tenant.as_deref(), Some("acme"));
    assert_eq!(a.status, json!({"phase": "Created"}));
    let rv1 = a.resource_version().unwrap();

    let (b, o) = apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    assert_eq!(o, Outcome::Unchanged);
    assert_eq!(b.resource_version(), Some(rv1));

    let (c, o) = apply(&s, key("acme", "r"), json!({"class": "go"}), Some(rv1)).unwrap();
    assert_eq!(o, Outcome::Updated);
    assert_eq!(c.metadata.generation, Some(2));
    assert_eq!(c.metadata.uid, a.metadata.uid);
    assert!(c.resource_version().unwrap() > rv1);
    assert_eq!(
        c.status,
        json!({"phase": "Created"}),
        "apply never touches status"
    );
}

#[test]
fn stale_resource_version_conflicts() {
    let s = Store::open_in_memory().unwrap();
    let (a, _) = apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    let rv = a.resource_version().unwrap();
    apply(&s, key("acme", "r"), json!({"class": "go"}), Some(rv)).unwrap();
    let err = apply(&s, key("acme", "r"), json!({"class": "rs"}), Some(rv)).unwrap_err();
    assert!(matches!(err, StoreError::Conflict(_)), "{err}");
    let err = apply(&s, key("acme", "new"), json!({"class": "rs"}), Some(1)).unwrap_err();
    assert!(matches!(err, StoreError::Conflict(_)), "{err}");
}

#[test]
fn tenants_never_see_each_other() {
    let s = Store::open_in_memory().unwrap();
    apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    apply(&s, key("globex", "r"), json!({"class": "go"}), None).unwrap();
    assert_eq!(
        s.get(key("acme", "r")).unwrap().unwrap().spec,
        json!({"class": "py"})
    );
    assert_eq!(
        s.get(key("globex", "r")).unwrap().unwrap().spec,
        json!({"class": "go"})
    );
    assert!(s.get(key("initech", "r")).unwrap().is_none());
    let (acme, _) = s.list_all("acme", G, "Agent").unwrap();
    assert_eq!(acme.len(), 1);
    assert_eq!(acme[0].metadata.tenant.as_deref(), Some("acme"));
    assert!(s.delete(key("initech", "r"), None, "t").is_err());
}

#[test]
fn delete_keeps_journal_and_recreate_gets_new_uid() {
    let s = Store::open_in_memory().unwrap();
    let (a, _) = apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    let old_uid = a.metadata.uid.clone().unwrap();
    s.delete(key("acme", "r"), None, "t").unwrap();
    assert!(s.get(key("acme", "r")).unwrap().is_none());
    let (b, o) = apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    assert_eq!(o, Outcome::Created);
    assert_ne!(b.metadata.uid.as_deref(), Some(old_uid.as_str()));
    let old = s.events_for_uid(&old_uid, 0, 100).unwrap();
    let types: Vec<_> = old.iter().map(|e| e.event_type.as_str()).collect();
    assert_eq!(types, [EVENT_APPLIED, EVENT_DELETED]);
    assert_eq!(
        old[1].payload["spec"],
        json!({"class": "py"}),
        "deleted event carries last state"
    );
}

#[test]
fn status_check_can_refuse() {
    let s = Store::open_in_memory().unwrap();
    apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    let err = s
        .update_status(
            key("acme", "r"),
            json!({"phase": "Suspended"}),
            None,
            "c",
            |_, _| Err("Created -> Suspended is not a legal transition".into()),
        )
        .unwrap_err();
    assert!(matches!(err, StoreError::Rejected(_)));
    let (o, out) = s
        .update_status(
            key("acme", "r"),
            json!({"phase": "Running"}),
            None,
            "c",
            |old, new| {
                assert_eq!(old["phase"], "Created");
                assert_eq!(new["phase"], "Running");
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(out, Outcome::Updated);
    assert_eq!(o.status["phase"], "Running");
    assert_eq!(
        o.metadata.generation,
        Some(1),
        "status writes do not bump generation"
    );
}

#[test]
fn journal_is_append_only() {
    let s = Store::open_in_memory().unwrap();
    apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    let conn = s.lock().unwrap();
    let up = conn
        .execute("UPDATE events SET principal='mallory'", [])
        .unwrap_err();
    assert!(up.to_string().contains("append-only"), "{up}");
    let del = conn.execute("DELETE FROM events", []).unwrap_err();
    assert!(del.to_string().contains("append-only"), "{del}");
}

#[test]
fn concurrent_appends_are_gapless_per_object() {
    let s = Arc::new(Store::open_in_memory().unwrap());
    let (a, _) = apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    let uid = a.metadata.uid.unwrap();
    let threads = 8;
    let per = 50;
    let hs: Vec<_> = (0..threads)
        .map(|t| {
            let s = s.clone();
            let uid = uid.clone();
            std::thread::spawn(move || {
                for i in 0..per {
                    s.append(NewEvent {
                        key: key("acme", "r"),
                        uid: &uid,
                        event_type: "tool_call",
                        principal: "t",
                        payload: &json!({"thread": t, "i": i}),
                    })
                    .unwrap();
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    let evs = s.events_for_uid(&uid, 0, 10_000).unwrap();
    let total = threads * per + 1;
    assert_eq!(evs.len(), total);
    for (i, e) in evs.iter().enumerate() {
        assert_eq!(e.object_seq, i as i64 + 1, "object_seq is gapless");
    }
    assert!(
        evs.windows(2).all(|w| w[0].seq < w[1].seq),
        "global seq follows object_seq"
    );
}

#[test]
fn subscribers_see_commits() {
    let s = Store::open_in_memory().unwrap();
    let mut rx = s.subscribe();
    let (a, _) = apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    let ev = rx.try_recv().unwrap();
    assert_eq!(Some(ev.seq), a.resource_version());
    assert_eq!(ev.event_type, EVENT_APPLIED);
    apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    assert!(rx.try_recv().is_err(), "unchanged applies write nothing");
}

#[test]
fn reopen_and_refuse_newer_schema() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("b.db");
    {
        let s = Store::open(&path).unwrap();
        apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    }
    let s = Store::open(&path).unwrap();
    assert!(
        s.get(key("acme", "r")).unwrap().is_some(),
        "data survives reopen"
    );
    s.lock()
        .unwrap()
        .pragma_update(None, "user_version", LATEST_SCHEMA + 1)
        .unwrap();
    drop(s);
    let err = Store::open(&path).unwrap_err();
    assert!(matches!(err, StoreError::SchemaTooNew { .. }), "{err}");
}

#[test]
fn pages_and_tenant_scoped_catch_up() {
    let s = Store::open_in_memory().unwrap();
    for n in ["a", "b", "c", "d", "e"] {
        apply(&s, key("acme", n), json!({"class": "py"}), None).unwrap();
    }
    apply(&s, key("globex", "z"), json!({"class": "py"}), None).unwrap();
    let (p1, _, more) = s.list_page("acme", G, "Agent", None, 2).unwrap();
    assert_eq!(
        p1.iter()
            .map(|o| o.metadata.name.as_str())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert!(more);
    let (p3, _, more) = s.list_page("acme", G, "Agent", Some("d"), 2).unwrap();
    assert_eq!(p3.len(), 1);
    assert!(!more);
    let acme = s.events_after("acme", G, "Agent", 0, 100).unwrap();
    assert_eq!(acme.len(), 5);
    assert!(acme.iter().all(|e| e.tenant == "acme"));
}

#[test]
fn every_tenants_journal_after_a_sequence_in_order() {
    let s = Store::open_in_memory().unwrap();
    apply(&s, key("acme", "a"), json!({"class": "py"}), None).unwrap();
    apply(&s, key("globex", "z"), json!({"class": "py"}), None).unwrap();
    s.apply(Apply {
        key: Key {
            tenant: "acme",
            group: G,
            kind: "Policy",
            name: "default",
        },
        api_version: AV,
        spec: &json!({}),
        labels: &BTreeMap::new(),
        initial_status: json!({}),
        expected_rv: None,
        principal: "test",
        uid: None,
    })
    .unwrap();
    apply(&s, key("acme", "b"), json!({"class": "py"}), None).unwrap();
    let all = s.events_after_all(G, "Agent", 0, None, 100).unwrap();
    assert_eq!(
        all.iter()
            .map(|e| (e.tenant.as_str(), e.name.as_str()))
            .collect::<Vec<_>>(),
        [("acme", "a"), ("globex", "z"), ("acme", "b")]
    );
    assert!(all.windows(2).all(|w| w[0].seq < w[1].seq));
    let after = s
        .events_after_all(G, "Agent", all[0].seq, None, 100)
        .unwrap();
    assert_eq!(after.len(), 2);
    let acme = s
        .events_after_all(G, "Agent", 0, Some("acme"), 100)
        .unwrap();
    assert_eq!(acme.len(), 2);
    assert_eq!(s.events_after_all(G, "Agent", 0, None, 1).unwrap().len(), 1);
}

#[test]
fn file_store_reads_its_own_writes_and_batches_appends() {
    let dir = tempfile::tempdir().unwrap();
    let s = Arc::new(Store::open(&dir.path().join("b.db")).unwrap());
    let (a, _) = apply(&s, key("acme", "r"), json!({"class": "py"}), None).unwrap();
    // Reads go to the reader connections; a committed write must be visible at once.
    assert_eq!(
        s.get(key("acme", "r")).unwrap().unwrap().metadata.uid,
        a.metadata.uid
    );
    let uid = a.metadata.uid.clone().unwrap();
    let payload = json!({"n": 1});
    let batch: Vec<NewEvent<'_>> = (0..50)
        .map(|_| NewEvent {
            key: key("acme", "r"),
            uid: &uid,
            event_type: "tool_call",
            principal: "test",
            payload: &payload,
        })
        .collect();
    let evs = s.append_batch(&batch).unwrap();
    assert_eq!(evs.len(), 50);
    assert!(
        evs.windows(2)
            .all(|w| w[1].seq == w[0].seq + 1 && w[1].object_seq == w[0].object_seq + 1)
    );
    assert_eq!(s.events_for_uid(&uid, 0, 1000).unwrap().len(), 51);
    let (objs, head, _) = s.list_page("acme", G, "Agent", None, 10).unwrap();
    assert_eq!(objs.len(), 1);
    assert_eq!(head, evs.last().unwrap().seq);

    // Concurrent readers and a writer: every read sees a complete object.
    let writer = {
        let s = s.clone();
        std::thread::spawn(move || {
            for i in 0..200 {
                apply(
                    &s,
                    key("acme", &format!("w{i}")),
                    json!({"class": "py"}),
                    None,
                )
                .unwrap();
            }
        })
    };
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let s = s.clone();
            std::thread::spawn(move || {
                for _ in 0..200 {
                    let (objs, _, _) = s.list_page("acme", G, "Agent", None, 1000).unwrap();
                    assert!(objs.iter().all(|o| o.metadata.uid.is_some()));
                }
            })
        })
        .collect();
    writer.join().unwrap();
    for r in readers {
        r.join().unwrap();
    }
    assert_eq!(
        s.list_page("acme", G, "Agent", None, 1000).unwrap().0.len(),
        201
    );
}

#[test]
fn tokens_round_trip_and_revoke() {
    let s = Store::open_in_memory().unwrap();
    let t = TokenRecord {
        id: "abc".into(),
        name: "ci".into(),
        tenant: "acme".into(),
        platform_admin: false,
        secret_sha256: "deadbeef".into(),
        created_at: Utc::now(),
        expires_at: None,
        revoked_at: None,
        labels: [("team".to_owned(), "red".to_owned())].into(),
    };
    s.create_token(&t).unwrap();
    let got = s.token("abc").unwrap().unwrap();
    assert_eq!(
        (
            got.tenant.as_str(),
            got.secret_sha256.as_str(),
            got.revoked_at
        ),
        ("acme", "deadbeef", None)
    );
    assert_eq!(got.labels["team"], "red");
    assert_eq!(s.tokens().unwrap().len(), 1);
    assert!(s.revoke_token("abc").unwrap());
    assert!(!s.revoke_token("abc").unwrap(), "already revoked");
    assert!(s.token("abc").unwrap().unwrap().revoked_at.is_some());
    assert!(s.token("nope").unwrap().is_none());
}

#[test]
fn restore_keeps_the_uid_and_never_overwrites() {
    let s = Store::open_in_memory().unwrap();
    let mut obj = Object {
        api_version: AV.into(),
        kind: "Agent".into(),
        metadata: ObjectMeta {
            name: "a".into(),
            tenant: Some("t".into()),
            uid: Some("uid-1".into()),
            ..Default::default()
        },
        spec: json!({"class": "default"}),
        status: json!({"phase": "Suspended"}),
    };
    assert!(s.restore(key("t", "a"), &obj, "restore").unwrap());
    let got = s.get(key("t", "a")).unwrap().unwrap();
    assert_eq!(got.metadata.uid.as_deref(), Some("uid-1"));
    assert_eq!(got.status["phase"], "Suspended");
    assert_eq!(got.spec["class"], "default");
    assert!(got.metadata.resource_version.is_some());
    obj.spec = json!({"class": "other"});
    obj.metadata.uid = Some("uid-2".into());
    assert!(!s.restore(key("t", "a"), &obj, "restore").unwrap());
    let kept = s.get(key("t", "a")).unwrap().unwrap();
    assert_eq!(kept.metadata.uid.as_deref(), Some("uid-1"));
    assert_eq!(kept.spec["class"], "default");
}

#[test]
fn journal_entries_leave_secrets_out() {
    let s = Store::open_in_memory().unwrap();
    let spec = json!({"class": "py", "env": [{"name": "TOKEN", "value": "s3cret"}]});
    let (a, _) = apply(&s, key("acme", "r"), spec.clone(), None).unwrap();
    // The object keeps the value; its journal entry does not.
    assert_eq!(s.get(key("acme", "r")).unwrap().unwrap().spec, spec);
    let uid = a.metadata.uid.unwrap();
    let evs = s.events_for_uid(&uid, 0, 10).unwrap();
    assert_eq!(evs[0].payload["spec"]["env"], json!([{"name": "TOKEN"}]));
    assert!(!evs.iter().any(|e| e.payload.to_string().contains("s3cret")));
}

#[test]
fn exposed_ports_are_found_by_slug_and_a_slug_names_one_port() {
    let s = Store::open_in_memory().unwrap();
    let ports = |list: Value| json!({"class": "py", "ports": list});
    apply(
        &s,
        key("acme", "web"),
        ports(
            json!([{"port": 8000, "slug": "docs"}, {"port": 3000, "slug": "app", "public": true}]),
        ),
        None,
    )
    .unwrap();
    assert_eq!(
        s.port("docs").unwrap(),
        Some(PortRoute {
            tenant: "acme".into(),
            name: "web".into(),
            port: 8000,
            public: false
        })
    );
    assert!(s.port("app").unwrap().unwrap().public);
    let taken = apply(
        &s,
        key("globex", "web"),
        ports(json!([{"port": 80, "slug": "docs"}])),
        None,
    );
    assert!(
        matches!(taken, Err(StoreError::Conflict(ref m)) if m.contains("docs")),
        "{taken:?}"
    );
    assert!(
        s.get(key("globex", "web")).unwrap().is_none(),
        "the refused agent is not written"
    );
    // Dropping a port frees its slug; deleting the agent frees the rest.
    apply(
        &s,
        key("acme", "web"),
        ports(json!([{"port": 3000, "slug": "app"}])),
        None,
    )
    .unwrap();
    assert_eq!(s.port("docs").unwrap(), None);
    assert!(!s.port("app").unwrap().unwrap().public);
    apply(
        &s,
        key("globex", "web"),
        ports(json!([{"port": 80, "slug": "docs"}])),
        None,
    )
    .unwrap();
    s.delete(key("acme", "web"), None, "test").unwrap();
    assert_eq!(s.port("app").unwrap(), None);
    // Other kinds never claim slugs.
    let other = Key {
        kind: "Thing",
        ..key("acme", "t")
    };
    apply(
        &s,
        other,
        ports(json!([{"port": 1, "slug": "thing"}])),
        None,
    )
    .unwrap();
    assert_eq!(s.port("thing").unwrap(), None);
}

/// Concurrent writers share fsyncs (group commit) and every acknowledged write is on disk.
#[cfg(target_os = "linux")]
#[test]
fn concurrent_writes_share_fsyncs_and_survive_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("basera.db");
    let s = Arc::new(Store::open(&path).unwrap());
    let (threads, each) = (16, 20);
    let start = Arc::new(std::sync::Barrier::new(threads));
    let workers: Vec<_> = (0..threads)
        .map(|t| {
            let (s, start) = (s.clone(), start.clone());
            std::thread::spawn(move || {
                start.wait();
                for i in 0..each {
                    let name = format!("a-{t}-{i}");
                    apply(&s, key("acme", &name), json!({"class": "py"}), None).unwrap();
                }
            })
        })
        .collect();
    for w in workers {
        w.join().unwrap();
    }
    let commits = (threads * each) as u64;
    let syncs = s.fsyncs();
    assert!(syncs > 0, "writes were made durable");
    assert!(
        syncs < commits,
        "{syncs} fsyncs for {commits} commits: none shared"
    );
    drop(s);
    let s = Store::open(&path).unwrap();
    let (objs, _) = s.list_all("acme", G, "Agent").unwrap();
    assert_eq!(objs.len(), threads * each);
}
