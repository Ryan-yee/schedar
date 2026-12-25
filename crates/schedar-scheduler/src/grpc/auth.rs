//! Bearer token authentication for Worker gRPC streams.

use tonic::metadata::MetadataMap;
use tonic::Status;

/// Validates the gRPC `authorization: Bearer <token>` metadata header when a token is configured.
///
/// Leading and trailing whitespace on `expected_token` is trimmed; an empty token after trimming
/// disables authentication, matching worker client behavior.
// Preserves the public `tonic::Status` return type required by gRPC callers.
#[allow(clippy::result_large_err)]
pub fn validate_bearer_token(
    metadata: &MetadataMap,
    expected_token: Option<&str>,
) -> Result<(), Status> {
    let Some(expected) = expected_token.map(str::trim).filter(|t| !t.is_empty()) else {
        return Ok(());
    };

    let raw = metadata
        .get("authorization")
        .ok_or_else(|| Status::unauthenticated("missing authorization metadata"))?
        .to_str()
        .map_err(|_| Status::unauthenticated("invalid authorization metadata encoding"))?;

    let (scheme, token) = raw
        .split_once(' ')
        .ok_or_else(|| Status::unauthenticated("authorization header must use Bearer scheme"))?;

    if !scheme.eq_ignore_ascii_case("bearer")
        || !constant_time_eq(token.as_bytes(), expected.as_bytes())
    {
        return Err(Status::unauthenticated("invalid worker bearer token"));
    }

    Ok(())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use tonic::metadata::{MetadataMap, MetadataValue};

    use super::validate_bearer_token;

    #[test]
    fn trims_whitespace_around_expected_token() {
        let mut meta = MetadataMap::new();
        meta.insert(
            "authorization",
            MetadataValue::from_static("Bearer secret-123"),
        );

        assert!(validate_bearer_token(&meta, Some("  secret-123  ")).is_ok());
        assert!(validate_bearer_token(&meta, Some("\tsecret-123\r\n")).is_ok());
        assert!(validate_bearer_token(&meta, Some("  secret-999\n")).is_err());
    }

    #[test]
    fn whitespace_only_expected_token_disables_auth() {
        let empty = MetadataMap::new();

        assert!(validate_bearer_token(&empty, Some("   ")).is_ok());
        assert!(validate_bearer_token(&empty, Some("\t\r\n")).is_ok());
    }
}
