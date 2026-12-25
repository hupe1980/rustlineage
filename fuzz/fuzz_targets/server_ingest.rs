#![no_main]

use libfuzzer_sys::fuzz_target;
use rustlineage::server::{Ingested, Lineage};
use std::sync::OnceLock;

// Ingest refuses or keeps any bytes without panicking, and whatever it keeps can be read back.
fuzz_target!(|data: &[u8]| {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    let runtime = RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("a runtime")
    });
    runtime.block_on(async {
        let lineage = Lineage::in_memory();
        let batch = [b"[", data, b",", data, b"]"].concat();
        if let Ok(report) = lineage.ingest_batch(&batch).await {
            let summary = report.summary;
            assert_eq!(summary.received, summary.successful + summary.failed);
        }
        let lineage = Lineage::in_memory();
        if let Ok(Ingested::Stored(seq)) = lineage.ingest_json(data).await {
            let stored = lineage.events(seq - 1, 1);
            serde_json::from_str::<rustlineage::Event>(&stored[0].json).expect("stored JSON parses");
            for ns in lineage.namespaces() {
                let _ = lineage.jobs(&ns.name, Default::default());
                let _ = lineage.datasets(&ns.name, Default::default());
            }
        }
    });
});
