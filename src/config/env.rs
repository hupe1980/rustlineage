//! `OPENLINEAGE__A__B=value` variables as a JSON tree, the Python client's way.

use serde_json::{Map, Value};

const PREFIX: &str = "OPENLINEAGE__";

/// The tree of all `OPENLINEAGE__…` variables. Key segments are lower-cased; values are JSON when
/// they parse as an object, array, boolean or null and stay text otherwise (numbers too, so
/// `apiKey=0123` keeps its zero); a shallower variable replaces deeper ones.
pub(crate) fn tree<'a>(vars: impl Iterator<Item = (&'a str, &'a str)>) -> Value {
    let mut entries: Vec<(&str, &str)> =
        vars.filter(|(name, _)| name.starts_with(PREFIX)).collect();
    entries.sort_by(|a, b| b.0.cmp(a.0));
    let mut root = Value::Object(Map::new());
    for (name, raw) in entries {
        let path: Vec<String> = name[PREFIX.len()..]
            .split("__")
            .map(str::to_lowercase)
            .collect();
        if path.iter().any(String::is_empty) {
            continue;
        }
        set(&mut root, &path, parse(raw));
    }
    root
}

fn parse(raw: &str) -> Value {
    match serde_json::from_str::<Value>(raw) {
        Ok(Value::Number(_)) | Err(_) => Value::String(raw.to_owned()),
        Ok(value) => value,
    }
}

fn set(root: &mut Value, path: &[String], value: Value) {
    let mut node = root;
    for segment in &path[..path.len() - 1] {
        if !node.is_object() {
            *node = Value::Object(Map::new());
        }
        node = node
            .as_object_mut()
            .expect("just made an object")
            .entry(segment.clone())
            .or_insert_with(|| Value::Object(Map::new()));
    }
    if !node.is_object() {
        *node = Value::Object(Map::new());
    }
    node.as_object_mut()
        .expect("just made an object")
        .insert(path[path.len() - 1].clone(), value);
}

/// `over` merged onto `under`: maps merge recursively, anything else in `over` wins.
pub(crate) fn merge(under: Value, over: Value) -> Value {
    match (under, over) {
        (Value::Object(mut base), Value::Object(top)) => {
            for (key, value) in top {
                let merged = match base.remove(&key) {
                    Some(existing) => merge(existing, value),
                    None => value,
                };
                base.insert(key, merged);
            }
            Value::Object(base)
        }
        (_, over) => over,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn variables_become_a_tree() {
        let vars = [
            ("OPENLINEAGE__TRANSPORT__TYPE", "http"),
            ("OPENLINEAGE__TRANSPORT__URL", "http://x"),
            (
                "OPENLINEAGE__TRANSPORT__AUTH",
                r#"{"type":"api_key","apiKey":"k"}"#,
            ),
            ("OPENLINEAGE__TRANSPORT__TIMEOUT", "0.50"),
            ("OPENLINEAGE__TRANSPORT__VERIFY", "true"),
            ("OTHER", "ignored"),
        ];
        assert_eq!(
            tree(vars.into_iter()),
            json!({"transport": {"type": "http", "url": "http://x", "auth": {"type": "api_key", "apiKey": "k"}, "timeout": "0.50", "verify": true}})
        );
    }

    #[test]
    fn a_shallower_variable_replaces_deeper_ones() {
        let vars = [
            ("OPENLINEAGE__TRANSPORT", r#"{"type":"console"}"#),
            ("OPENLINEAGE__TRANSPORT__TYPE", "http"),
        ];
        assert_eq!(
            tree(vars.into_iter()),
            json!({"transport": {"type": "console"}})
        );
    }

    #[test]
    fn merge_is_deep_and_the_top_wins() {
        let merged = merge(
            json!({"transport": {"type": "http", "url": "a"}, "x": [1]}),
            json!({"transport": {"url": "b"}, "x": [2]}),
        );
        assert_eq!(
            merged,
            json!({"transport": {"type": "http", "url": "b"}, "x": [2]})
        );
    }
}
