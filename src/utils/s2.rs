use crate::utils::plugin_options::PluginOptions;
use s2_sdk::{S2, S2Config, S2Endpoints};
use std::time::Duration;
use streamling_common::data::RowKind;
use streamling_plugin::PluginError;

/// Builds an S2 client with the crate-standard bootstrap (default finite
/// retry policy; callers needing different retries derive a handle via
/// `with_retry`, sharing the HTTP/2 connection pool).
pub fn s2_client(
    access_token: String,
    request_timeout: Duration,
    endpoints: Option<S2Endpoints>,
) -> Result<S2, PluginError> {
    let mut config = S2Config::new(access_token).with_request_timeout(request_timeout);
    if let Some(endpoints) = endpoints {
        config = config.with_endpoints(endpoints);
    }
    S2::new(config)
        .map_err(|e| PluginError::Internal(format!("failed to construct S2 client: {e}")))
}

/// Record header carrying the row kind, Debezium-encoded — the same
/// convention streamling's Kafka sink uses for message headers. One
/// definition for both halves of the S2 round-trip contract.
pub const DBZ_OP_HEADER: &str = "dbz.op";

/// `_gs_op` row kind → Debezium op, as the sink writes it. Keyed on the
/// engine's `RowKind` (exhaustively — a new upstream variant fails
/// compilation here) with the same encoding as `RowKind::to_dbz_op`, but
/// returning `&'static str` for the per-record hot path.
pub fn dbz_op_from_row_kind(kind: &str) -> Option<&'static str> {
    Some(match kind.parse::<RowKind>().ok()? {
        RowKind::Insert => "c",
        RowKind::Update => "u",
        RowKind::Delete => "d",
    })
}

/// Debezium op → `_gs_op` row kind, as the source restores it; None for
/// unrecognized values (a non-panicking `RowKind::from_dbz_op`).
pub fn row_kind_from_dbz_op(op: &[u8]) -> Option<&'static str> {
    let kind = match op {
        b"c" | b"r" => RowKind::Insert,
        b"u" => RowKind::Update,
        b"d" => RowKind::Delete,
        _ => return None,
    };
    Some(match kind {
        RowKind::Insert => "i",
        RowKind::Update => "u",
        RowKind::Delete => "d",
    })
}

/// Reads the shared `endpoint` option: empty/unset means the default S2
/// endpoints, anything else is an S2-compatible override (e.g. s2-lite).
pub fn optional_endpoints(opts: &PluginOptions) -> Result<Option<S2Endpoints>, PluginError> {
    match opts.get_or("endpoint", "").as_str() {
        "" => Ok(None),
        endpoint => Ok(Some(s2_endpoints(endpoint)?)),
    }
}

/// Builds S2 endpoints from a single endpoint override (e.g. s2-lite).
pub fn s2_endpoints(endpoint: &str) -> Result<S2Endpoints, PluginError> {
    S2Endpoints::single(endpoint)
        .map_err(|e| PluginError::Internal(format!("invalid S2 endpoint: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The plugin-side mapping must stay byte-identical to the engine's
    /// Kafka-sink/source encoding.
    #[test]
    fn dbz_mappings_match_the_engine() {
        for kind in [RowKind::Insert, RowKind::Update, RowKind::Delete] {
            assert_eq!(
                dbz_op_from_row_kind(&kind.to_str()),
                Some(kind.to_dbz_op().as_str()),
                "{kind:?} write mapping diverged from RowKind::to_dbz_op"
            );
        }
        for op in ["c", "r", "u", "d"] {
            assert_eq!(
                row_kind_from_dbz_op(op.as_bytes()),
                Some(RowKind::from_dbz_op(op).to_str().as_str()),
                "'{op}' read mapping diverged from RowKind::from_dbz_op"
            );
        }
        assert_eq!(row_kind_from_dbz_op(b"x"), None);
        assert_eq!(dbz_op_from_row_kind("x"), None);
    }

    #[test]
    fn optional_endpoints_and_client_validation() {
        let opts = |pairs: &[(&str, &str)]| {
            PluginOptions::for_test("s2_test", "STREAMLING__PLUGIN__S2_UTILS_TEST", pairs)
        };

        assert!(optional_endpoints(&opts(&[])).unwrap().is_none());
        assert!(
            optional_endpoints(&opts(&[("endpoint", "")]))
                .unwrap()
                .is_none()
        );

        let ep = optional_endpoints(&opts(&[("endpoint", "http://localhost:8080")]))
            .unwrap()
            .expect("override endpoint");
        assert_eq!(ep.account_endpoint(), "http://localhost:8080");
        assert!(ep.uses_basin_header());

        let err = optional_endpoints(&opts(&[("endpoint", "not a url")])).unwrap_err();
        assert!(err.to_string().contains("endpoint"), "got {err}");

        assert!(s2_client("token".to_string(), Duration::from_secs(5), Some(ep)).is_ok());
        assert!(s2_client(String::new(), Duration::from_secs(5), None).is_err());
        assert!(s2_client("token".to_string(), Duration::ZERO, None).is_err());
    }
}
