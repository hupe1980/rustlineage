#![no_main]

use libfuzzer_sys::fuzz_target;
use rustlineage::Event;

// Whatever parses writes back to JSON that parses to the same event.
fuzz_target!(|data: &[u8]| {
    if let Ok(event) = serde_json::from_slice::<Event>(data) {
        let written = serde_json::to_vec(&event).expect("a parsed event serialises");
        let reparsed: Event = serde_json::from_slice(&written).expect("written JSON parses");
        assert_eq!(reparsed, event);
    }
});
