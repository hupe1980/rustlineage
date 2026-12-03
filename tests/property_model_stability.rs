//! Any names and any custom facet content survive a write and a read unchanged.

use proptest::prelude::*;
use rustlineage::{Dataset, Event, Job, RunEvent};
use serde_json::json;
use uuid::Uuid;

proptest! {
    #[test]
    fn run_events_round_trip_exactly(
        namespace in "\\PC{1,24}",
        name in "\\PC{1,24}",
        input in "\\PC{1,24}",
        value in any::<String>(),
        number in any::<i64>(),
    ) {
        let mut event = RunEvent::start(Uuid::now_v7(), Job::new(&namespace, &name))
            .input(Dataset::new(&namespace, &input));
        event.run.facets.insert("x_prop", json!({
            "_producer": "https://example.test",
            "_schemaURL": "https://example.test/x.json",
            "value": value,
            "n": number,
        }));
        let event: Event = event.with_producer("https://example.test").into();
        let text = serde_json::to_string(&event).unwrap();
        let parsed: Event = serde_json::from_str(&text).unwrap();
        prop_assert_eq!(&parsed, &event);
        prop_assert_eq!(serde_json::to_string(&parsed).unwrap(), text);
    }
}

proptest! {
    #[test]
    fn floats_in_facets_round_trip_exactly(x in any::<f64>().prop_filter("finite", |x| x.is_finite())) {
        let raw = format!(r#"{{"eventTime":"2026-05-29T00:00:00Z","job":{{"namespace":"ns","name":"j","facets":{{"f":{{"_producer":"urn:p","_schemaURL":"urn:s","x":{}}}}}}},"producer":"urn:p","schemaURL":"urn:s"}}"#, serde_json::to_string(&x).unwrap());
        let event: Event = serde_json::from_str(&raw).unwrap();
        prop_assert_eq!(serde_json::to_string(&event).unwrap(), raw);
    }
}
