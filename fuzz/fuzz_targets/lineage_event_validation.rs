#![no_main]

use libfuzzer_sys::fuzz_target;
use rustlineage::Event;

// Validation of any parsable event finishes without panicking, whatever the nesting or size.
fuzz_target!(|data: &[u8]| {
    if let Ok(event) = serde_json::from_slice::<Event>(data) {
        if let Err(problems) = event.validate() {
            let _ = problems.to_string();
        }
    }
});
