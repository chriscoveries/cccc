//! Run each case in a fresh nextest process to isolate the global index and VmHWM.
use crate::ledger;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::Path;
use std::time::Instant;

const MIB: u64 = 1024 * 1024;
const SIZES: [u64; 3] = [259, 224, 171];

fn populate(path: &Path, group: usize, size: u64) -> String {
    fs::create_dir(path.parent().expect("group")).expect("create");
    let mut out = BufWriter::new(File::create(path).expect("ledger"));
    // One chat and its delivery occupy exactly 2 KiB together.
    let pairs = size * MIB / 2048;
    let padding = "x".repeat(2048);
    for i in 0..pairs {
        let message = format!(
            r#"{{"v":1,"id":"{i:032x}","ts":"2026-01-01T00:00:00Z","kind":"chat.message","group_id":"group{group}","by":"user","data":{{"message_mode":"send","to":["peer"],"text":""#
        );
        let delivery_id = i + pairs;
        let delivery = format!(
            r#"{{"v":1,"id":"{delivery_id:032x}","ts":"2026-01-01T00:00:01Z","kind":"runtime.delivery","group_id":"group{group}","by":"system","data":{{"source_event_id":"{i:032x}","actor_id":"peer","state":"accepted","delivery_evidence":"terminal_written"}}}}"#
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

fn cycle(budget: u64) {
    let dir = tempfile::tempdir().expect("fixture");
    let ledgers = SIZES
        .into_iter()
        .enumerate()
        .map(|(group, size)| {
            let path = dir.path().join(format!("group{group}/ledger.jsonl"));
            let target = populate(&path, group, size);
            (path, target)
        })
        .collect::<Vec<_>>();
    {
        let mut cache = super::cache().lock().expect("cache");
        assert!(cache.entries.is_empty());
        cache.max_source_bytes = budget;
    }
    let started = Instant::now();
    for round in 1..=5 {
        for (path, target) in &ledgers {
            let event = ledger::find_event(path, target)
                .expect("lookup")
                .expect("present");
            assert_eq!(event.id, *target);
            assert_eq!(event.kind, "chat.message");
        }
        let stats = super::stats();
        eprintln!(
            "INDEX_CYCLES budget_mib={} round={round} reads={} builds={} evictions={} hits={} entries={} weight_kib={} peak_kib={} rss_kib={} elapsed_ms={}",
            budget / MIB,
            round * 3,
            stats.index_rebuilds,
            stats.evictions,
            stats.hits,
            stats.entries,
            stats.budget_bytes / 1024,
            memory("VmHWM:"),
            memory("VmRSS:"),
            started.elapsed().as_millis()
        );
    }
    assert_eq!(super::stats().index_rebuilds, 0);
    assert_eq!(super::stats().entries, 0);
    // Exercise the indexed fallback after measuring all recent reads.
    for (path, _) in &ledgers {
        let oldest = ledger::find_event(path, &format!("{:032x}", 0))
            .expect("old lookup")
            .expect("oldest");
        assert_eq!(oldest.kind, "chat.message");
    }
    let stats = super::stats();
    assert_eq!(stats.index_rebuilds, 3);
    eprintln!(
        "INDEX_CYCLES fallback_oldest=3 builds={} evictions={} entries={} peak_kib={} rss_kib={}",
        stats.index_rebuilds,
        stats.evictions,
        stats.entries,
        memory("VmHWM:"),
        memory("VmRSS:")
    );
}

#[test]
fn default_budget() {
    cycle(super::MAX_SOURCE_BYTES);
}
