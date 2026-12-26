//! Data format marker: a directory gets `FORMAT` on first start; a
//! directory from a NEWER format is refused with a clear message and left
//! untouched (downgrades fail safe).

use sieveplate_engine::{check_data_format, DataFormat, Host, HostConfig, DATA_FORMAT};

fn cfg() -> HostConfig {
    HostConfig {
        host: "f".into(),
        vats: vec!["core".into()],
        mailbox_capacity: 64,
        worker_exe: None,
        drain_on_shutdown: true,
        max_blocked_senders_per_vat: sieveplate_engine::DEFAULT_MAX_BLOCKED_SENDERS,
    }
}

#[tokio::test]
async fn marker_written_and_newer_format_refused() {
    let root = std::env::temp_dir().join(format!("sp-format-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let h = Host::start(cfg(), &root).unwrap();
    h.shutdown().await;
    drop(h);
    let m: DataFormat =
        serde_json::from_slice(&std::fs::read(root.join("FORMAT")).unwrap()).unwrap();
    // (Format 3 once a state is stored as what changed.)
    assert_eq!(m.format, 2);
    assert!(check_data_format(&root).is_ok());

    let newer = DataFormat {
        format: DATA_FORMAT + 1,
        written_by: "9.9.9".into(),
    };
    let bytes = serde_json::to_vec(&newer).unwrap();
    std::fs::write(root.join("FORMAT"), &bytes).unwrap();
    let err = match Host::start(cfg(), &root) {
        Ok(_) => panic!("a newer data format must be refused"),
        Err(e) => e.to_string(),
    };
    assert!(err.contains("written by sieveplate 9.9.9"), "{err}");
    assert!(err.contains("not changed"), "{err}");
    assert_eq!(
        std::fs::read(root.join("FORMAT")).unwrap(),
        bytes,
        "marker left as it was"
    );
}
