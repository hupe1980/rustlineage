/// Validate that a string looks like a URI (RFC 3986 scheme + at least one path char).
///
/// This is a **structural** check: it verifies that the string has a valid
/// scheme prefix (`[A-Za-z][A-Za-z0-9+\-.]*:`), is not empty, contains no
/// whitespace, and — for `http`/`https` — has at least a non-empty authority.
///
/// It does **not** perform DNS resolution, validate ports, or decode
/// percent-encoding.  Use it as a fast gate for `producer` and `_producer`
/// fields before accepting an event.
pub(crate) fn is_uri_like_format(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_whitespace) {
        return false;
    }

    let Some(colon_index) = trimmed.find(':') else {
        return false;
    };

    // Scheme must start at position 0 and have at least one character after the colon.
    if colon_index == 0 || colon_index + 1 >= trimmed.len() {
        return false;
    }

    let (scheme, remainder) = trimmed.split_at(colon_index);
    let mut chars = scheme.chars();
    let Some(first) = chars.next() else {
        return false;
    };

    // RFC 3986 §3.1: scheme = ALPHA *( ALPHA / DIGIT / "+" / "-" / "." )
    if !first.is_ascii_alphabetic() {
        return false;
    }

    if !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')) {
        return false;
    }

    let after_colon = &remainder[1..];

    if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
        if !after_colon.starts_with("//") {
            return false;
        }

        let authority = &after_colon[2..];
        if authority.is_empty() {
            return false;
        }

        let host = authority
            .split(&['/', '?', '#'][..])
            .next()
            .unwrap_or_default();
        if host.is_empty() || host.starts_with(':') {
            return false;
        }
    }

    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_https_url() {
        assert!(is_uri_like_format("https://example.com/pipeline"));
        assert!(is_uri_like_format("https://example.com"));
        assert!(is_uri_like_format("https://example.com/path?q=1#fragment"));
        assert!(is_uri_like_format("https://user:pass@host:8080/path"));
    }

    #[test]
    fn valid_http_url() {
        assert!(is_uri_like_format("http://localhost:8080/lineage"));
        assert!(is_uri_like_format("http://example.com"));
    }

    #[test]
    fn valid_non_http_schemes() {
        assert!(is_uri_like_format(
            "urn:uuid:6e8bc430-9c3a-11d9-9669-0800200c9a66"
        ));
        assert!(is_uri_like_format("urn:company:service:pipeline"));
        assert!(is_uri_like_format("mailto:user@example.com"));
        assert!(is_uri_like_format(
            "classpath://org.apache.spark.SparkContext"
        ));
        assert!(is_uri_like_format("file:///tmp/lineage.json"));
        assert!(is_uri_like_format("custom+scheme-1.0://host/path"));
    }

    #[test]
    fn empty_and_whitespace_rejected() {
        assert!(!is_uri_like_format(""));
        assert!(!is_uri_like_format("   "));
        assert!(!is_uri_like_format("https://ex ample.com"));
        assert!(!is_uri_like_format("urn:uuid with space"));
    }

    #[test]
    fn no_scheme_rejected() {
        assert!(!is_uri_like_format("example.com"));
        assert!(!is_uri_like_format("//example.com"));
    }

    #[test]
    fn invalid_scheme_characters_rejected() {
        assert!(!is_uri_like_format("1http://example.com")); // digit first
        assert!(!is_uri_like_format(":path")); // empty scheme
        assert!(!is_uri_like_format("sch eme://host")); // space in scheme
    }

    #[test]
    fn scheme_with_no_path_rejected() {
        assert!(!is_uri_like_format("https:")); // nothing after colon
        assert!(!is_uri_like_format("urn:")); // nothing after colon
    }

    #[test]
    fn http_missing_authority_rejected() {
        assert!(!is_uri_like_format("http://")); // empty authority
        assert!(!is_uri_like_format("http:/path")); // missing //
        assert!(!is_uri_like_format("https:path")); // missing //
        assert!(!is_uri_like_format("http://:8080")); // colon-only host
    }
}
