#![cfg(all(target_os = "linux", target_env = "gnu"))]

use cccc_core::{GroupStore, HomeLayout, ledger_index};
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;

#[global_allocator]
static ALLOCATOR: cccc_linux_memory::meter::Meter = cccc_linux_memory::meter::Meter;

const MIB: u64 = 1024 * 1024;
fn populate(path: &Path, group: &str, size: u64) {
    let mut out = BufWriter::new(File::create(path).expect("ledger"));
    // One chat and its delivery occupy exactly 2 KiB together.
    let pairs = size * MIB / 2048;
    let padding = "x".repeat(2048);
    for i in 0..pairs {
        let message = format!(
            r#"{{"v":1,"id":"{i:032x}","ts":"2026-01-01T00:00:00Z","kind":"chat.message","group_id":"{group}","by":"user","data":{{"message_mode":"send","to":["peer"],"text":""#
        );
        let delivery_id = i + pairs;
        let delivery = format!(
            r#"{{"v":1,"id":"{delivery_id:032x}","ts":"2026-01-01T00:00:01Z","kind":"runtime.delivery","group_id":"{group}","by":"system","data":{{"source_event_id":"{i:032x}","actor_id":"peer","state":"accepted","delivery_evidence":"terminal_written"}}}}"#
        );
        let suffix = "\"}}\n";
        let pad = 2048 - message.len() - suffix.len() - delivery.len() - 1;
        writeln!(out, "{message}{}{suffix}{delivery}", &padding[..pad]).expect("write");
    }
    out.flush().expect("flush");
    assert_eq!(fs::metadata(path).expect("size").len(), size * MIB);
}

#[tokio::test]
async fn idle_tick() {
    let dir = tempfile::tempdir().expect("fixture");
    let home = HomeLayout::from_path(dir.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    for size in [259, 224, 171] {
        let id = store.create("fixture", "").expect("group").group_id;
        let path = store.ledger_path(&id).expect("path");
        populate(&path, &id, size);
        for (case, original) in [
            ("before_cold", true),
            ("before_warm", true),
            ("after", false),
        ] {
            let builds = ledger_index::stats().index_rebuilds;
            let (bytes, held_ns) = cccc_daemon::measure_idle_tick(&home, &id, original).await;
            let rebuilt = ledger_index::stats().index_rebuilds - builds;
            eprintln!(
                "IDLE_TICK size_mib={size} case={case} bytes={bytes} hold_ns={held_ns} builds={rebuilt}"
            );
            assert_eq!(rebuilt, u64::from(case == "before_cold"));
            if !original {
                assert!(bytes < 4096);
            }
        }
    }
}
