//! Facets: atomic subtree clone + consistent restore, including failures
//! mid-clone and mid-restore.

use std::time::Duration;

use sieveplate_core::Port;
use sieveplate_engine::facets::FacetFault;
use sieveplate_engine::{CapSpec, CellSpec, Host, HostConfig, Isolation};

fn host(tag: &str) -> Host {
    let r = std::env::temp_dir().join(format!("sp-facets-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&r);
    Host::start(
        HostConfig {
            host: "h".into(),
            vats: vec!["core".into()],
            mailbox_capacity: 1024,
            worker_exe: None,
            drain_on_shutdown: true,
            max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
        },
        &r,
    )
    .unwrap()
}

fn cell(name: &str, caps: &[&str]) -> CellSpec {
    CellSpec {
        name: name.into(),
        vat: "core".into(),
        template: "builtin:counter".into(),
        caps: caps
            .iter()
            .map(|c| CapSpec {
                to: c.to_string(),
                rights: vec!["send".into(), "call".into()],
            })
            .collect(),
        sleep_after_ms: None,
        persist_on_turn: true,
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    }
}

async fn add(h: &Host, c: &str, n: u64) {
    h.fabric
        .call(
            Port::new("h", "core", c),
            "add",
            n.to_le_bytes().to_vec(),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
}

async fn get(h: &Host, c: &str) -> u64 {
    let b = h
        .fabric
        .call(
            Port::new("h", "core", c),
            "get",
            vec![],
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

/// parent → {kid1, kid2}, kid1 → grandkid, plus an unrelated cell.
async fn tree(h: &Host) {
    h.create_cell(&cell("grandkid", &[])).await.unwrap();
    h.create_cell(&cell("kid1", &["grandkid"])).await.unwrap();
    h.create_cell(&cell("kid2", &[])).await.unwrap();
    h.create_cell(&cell("parent", &["kid1", "kid2"]))
        .await
        .unwrap();
    h.create_cell(&cell("other", &[])).await.unwrap();
    for (i, c) in ["parent", "kid1", "kid2", "grandkid", "other"]
        .iter()
        .enumerate()
    {
        add(h, c, (i as u64 + 1) * 10).await;
    }
}

const SUBTREE: [&str; 4] = ["parent", "kid1", "kid2", "grandkid"];

#[tokio::test]
async fn facets_clone_subtree_and_restore_whole_set() {
    let h = host("ok");
    tree(&h).await;
    let clone = h.clone_subtree("core", "parent").await.unwrap();
    let names: Vec<&str> = clone.members.iter().map(|m| m.name.as_str()).collect();
    assert_eq!(names, vec!["parent", "kid1", "kid2", "grandkid"]);
    assert_eq!(h.facet_clones().unwrap(), vec![clone.clone()]);
    // One commit record for the whole set.
    let recs: Vec<_> = h
        .log
        .records()
        .unwrap()
        .into_iter()
        .filter(|r| r.kind == "facet.clone")
        .collect();
    assert_eq!(recs.len(), 1);

    for c in SUBTREE.iter().chain(["other"].iter()) {
        add(&h, c, 1000).await;
    }
    h.restore_subtree(&clone.id).await.unwrap();
    for (i, c) in SUBTREE.iter().enumerate() {
        assert_eq!(get(&h, c).await, (i as u64 + 1) * 10, "{c} restored");
    }
    assert_eq!(get(&h, "other").await, 1050, "non-member untouched");
    // Capability edges survive restore (the subtree is still a subtree).
    let again = h.clone_subtree("core", "parent").await.unwrap();
    assert_eq!(again.members.len(), 4);
}

#[tokio::test]
async fn facets_failure_mid_clone_leaves_no_clone() {
    let h = host("fail-clone");
    tree(&h).await;
    let err = h
        .clone_subtree_with("core", "parent", FacetFault::CloneBeforeCommit)
        .await;
    assert!(err.is_err());
    assert!(h.facet_clones().unwrap().is_empty(), "no partial clone");
    // Missing root: whole operation fails, nothing committed.
    assert!(h.clone_subtree("core", "nope").await.is_err());
    assert!(h.facet_clones().unwrap().is_empty());
}

#[tokio::test]
async fn facets_failure_mid_restore_keeps_set_consistent() {
    let h = host("fail-restore");
    tree(&h).await;
    let clone = h.clone_subtree("core", "parent").await.unwrap();
    for c in SUBTREE {
        add(&h, c, 1000).await;
    }
    let r = h
        .restore_subtree_with(&clone.id, FacetFault::RestoreAfter(2))
        .await;
    assert!(r.is_err());
    // Rolled back to the pre-restore set: never half old, half new.
    for (i, c) in SUBTREE.iter().enumerate() {
        assert_eq!(get(&h, c).await, (i as u64 + 1) * 10 + 1000, "{c}");
    }
}
