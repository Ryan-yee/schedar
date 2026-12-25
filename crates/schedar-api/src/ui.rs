//! Embedded static Web UI served from `../../ui/dist` via `rust-embed`.

use axum::http::{header, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use rust_embed::Embed;

#[derive(Embed)]
#[folder = "../../ui/dist"]
struct UiAssets;

/// Serves embedded Web UI static assets with SPA fallback to `index.html`.
pub async fn static_handler(uri: Uri) -> Response {
    let raw_path = uri.path().trim_start_matches('/');

    // Explicit API/health/metrics paths that did not match a route should return 404 JSON,
    // not the SPA HTML page.
    if raw_path.starts_with("api/") {
        return (
            StatusCode::NOT_FOUND,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"error":"endpoint not found","code":"not_found"}"#,
        )
            .into_response();
    }

    let requested = if raw_path.is_empty() {
        "index.html"
    } else {
        raw_path
    };

    if let Some(asset) = UiAssets::get(requested) {
        return asset_response(requested, asset.data.into_owned());
    }

    // Return 404 for missing static asset paths instead of serving index.html.
    let last_segment = raw_path.rsplit('/').next().unwrap_or(raw_path);
    if raw_path.starts_with("assets/") || last_segment.contains('.') {
        return (StatusCode::NOT_FOUND, "Asset not found").into_response();
    }

    // SPA fallback for client-side routes without a file extension.
    if let Some(index) = UiAssets::get("index.html") {
        return asset_response("index.html", index.data.into_owned());
    }

    (StatusCode::NOT_FOUND, "Web UI assets not found").into_response()
}

fn asset_response(path: &str, body: Vec<u8>) -> Response {
    let mime = mime_guess::from_path(path).first_or_octet_stream();
    let cache_control = if path == "index.html" {
        "no-cache"
    } else if path.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "public, max-age=300"
    };
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, mime.as_ref().to_string()),
            (header::CACHE_CONTROL, cache_control.to_string()),
        ],
        body,
    )
        .into_response()
}
