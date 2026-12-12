#![cfg(target_os = "linux")]

use cccc_contracts::{Actor, DaemonRequest};
use cccc_core::{GroupStore, HomeLayout, actors, ledger, ledger_index};
use serde_json::json;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

const MIB: u64 = 1024 * 1024;
const SIZES: [u64; 8] = [259, 224, 171, 96, 64, 32, 12, 4];

fn populate(path: &Path, group: &str, size: u64) -> String {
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
    format!("{:032x}", pairs - 16)
}

fn memory(key: &str) -> u64 {
    fs::read_to_string("/proc/self/status")
        .expect("status")
        .lines()
        .find_map(|line| line.strip_prefix(key))
        .and_then(|line| line.split_whitespace().next())
        .and_then(|value| value.parse().ok())
        .expect("process memory in KiB")
}

struct Fixture {
    id: String,
    path: PathBuf,
    target: String,
}

fn request(home: &HomeLayout, op: &str, group: &Fixture) {
    let mut args = json!({"by":"user", "group_id":group.id});
    match op {
        "actor_list" => {}
        "task_list" => args["limit"] = json!(100),
        "ledger_tail" | "ledger_search" => {
            args["kind"] = json!("chat");
            args["limit"] = json!(50);
        }
        "ledger_statuses" => {
            args["event_ids"] = json!((0..50).map(|id| format!("{id:032x}")).collect::<Vec<_>>());
        }
        "message_history" => {
            args["actor_id"] = json!("peer");
            args["event_id"] = json!(group.target);
        }
        "inbox_summary" => args["cutoff"] = json!("2000-01-02T00:00:00Z"),
        _ => unreachable!(),
    }
    let response = cccc_daemon::handle_request(
        home,
        &DaemonRequest {
            v: 1,
            op: op.into(),
            args: args.as_object().expect("object").clone(),
        },
    );
    assert!(response.ok, "{op}: {:?}", response.error);
    match op {
        "message_history" => assert_eq!(response.result["messages"][0]["id"], group.target),
        "ledger_statuses" => assert_eq!(
            response.result["statuses"]
                .as_object()
                .expect("statuses")
                .len(),
            50
        ),
        "ledger_tail" | "ledger_search" => assert_eq!(response.result["count"], 50),
        _ => {}
    }
}

fn replay(mode: &str, budget: u64, tail: bool) {
    let dir = tempfile::tempdir().expect("fixture");
    let home = HomeLayout::from_path(dir.path().join("home")).expect("home");
    let store = GroupStore::new(home.clone()).expect("store");
    let mut fixtures = Vec::new();
    for size in SIZES {
        let mut group = store.create("replay", "").expect("group");
        actors::add(&mut group, Actor::new("peer")).expect("add");
        store.save(&group).expect("save");
        let id = group.group_id;
        let path = store.ledger_path(&id).expect("path");
        let target = populate(&path, &id, size);
        fixtures.push(Fixture { id, path, target });
    }
    ledger_index::set_replay_budget(budget * MIB);
    for op in [
        "actor_list",
        "task_list",
        "ledger_tail",
        "find_event",
        "find_event",
        "ledger_statuses",
        "ledger_search",
        "message_history",
        "inbox_summary",
    ] {
        let started = Instant::now();
        let before = ledger_index::stats();
        let mut rebuilt = Vec::new();
        for (f, size) in fixtures.iter().zip(SIZES) {
            let builds = ledger_index::stats().index_rebuilds;
            if op == "find_event" {
                let found = if tail {
                    ledger::find_event(&f.path, &f.target)
                } else {
                    ledger_index::replay_indexed_lookup(&f.path, &f.target)
                }
                .expect("lookup")
                .expect("present");
                assert_eq!(found.id, f.target);
            } else {
                request(&home, op, f);
            }
            if ledger_index::stats().index_rebuilds > builds {
                rebuilt.push(size);
            }
        }
        let after = ledger_index::stats();
        eprintln!(
            "MIXED_READS mode={mode} op={op} calls=8 builds={} evictions={} hits={} entries={} peak_kib={} rss_kib={} ms={} rebuilt_mib={rebuilt:?}",
            after.index_rebuilds - before.index_rebuilds,
            after.evictions - before.evictions,
            after.hits - before.hits,
            after.entries,
            memory("VmHWM:"),
            memory("VmRSS:"),
            started.elapsed().as_millis()
        );
    }
}

#[test]
fn default_index() {
    replay("default", 128, false);
}

#[test]
fn larger_index() {
    replay("larger", 4096, false);
}

#[test]
fn bounded_tail() {
    replay("tail", 128, true);
}
