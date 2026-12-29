//! OIDC / SSO discovery metadata, PKCE login/callback flow, and JWT token exchange handlers.

use axum::extract::{Query, State};
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::Json;
use serde::Deserialize;

use crate::auth::{record_audit, AuthPrincipal};
use crate::dto::{OidcConfigResponse, OidcExchangeRequest, OidcExchangeResponse};
use crate::error::{ApiError, ApiResult};
use crate::oidc::{validate_redirect_target, OidcClient, OidcStatePayload};
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct OidcLoginQuery {
    pub redirect: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct OidcCallbackQuery {
    pub code: Option<String>,
    pub state: Option<String>,
    pub error: Option<String>,
    pub error_description: Option<String>,
}

fn infer_callback_uri(state: &AppState, headers: &HeaderMap) -> String {
    if let Some(ref oidc) = state.auth.oidc {
        if let Some(ref configured) = oidc.config().redirect_url {
            if !configured.trim().is_empty() {
                return configured.trim().to_string();
            }
        }
    }
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("http");
    let host = headers
        .get("x-forwarded-host")
        .or_else(|| headers.get("host"))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("127.0.0.1:8080");
    format!("{proto}://{host}/api/v1/auth/oidc/callback")
}

fn url_encode_fragment_value(input: &str) -> String {
    url::form_urlencoded::byte_serialize(input.as_bytes()).collect()
}

fn build_success_redirect(target: &str, token: &str) -> String {
    let encoded = url_encode_fragment_value(token);
    if target.starts_with("http://") {
        let sep = if target.contains('?') { '&' } else { '?' };
        format!("{target}{sep}token={encoded}")
    } else if target.contains('#') {
        format!("{target}&oidc_token={encoded}")
    } else {
        format!("{target}#oidc_token={encoded}")
    }
}

fn build_error_redirect(target: &str, msg: &str) -> String {
    let encoded = url_encode_fragment_value(msg);
    if target.starts_with("http://") {
        let sep = if target.contains('?') { '&' } else { '?' };
        format!("{target}{sep}error={encoded}")
    } else {
        format!("/#oidc_error={encoded}")
    }
}

#[utoipa::path(
    get,
    path = "/api/v1/auth/oidc/config",
    tag = "security",
    responses((status = 200, description = "Public OIDC SSO configuration", body = OidcConfigResponse))
)]
pub async fn oidc_config(State(state): State<AppState>) -> Json<OidcConfigResponse> {
    match state.auth.oidc {
        Some(ref oidc) => Json(OidcConfigResponse {
            enabled: true,
            provider_name: Some(oidc.provider_name().to_string()),
            issuer: Some(oidc.issuer().to_string()),
            login_url: Some("/api/v1/auth/oidc/login".to_string()),
        }),
        None => Json(OidcConfigResponse {
            enabled: false,
            provider_name: None,
            issuer: None,
            login_url: None,
        }),
    }
}

/// Starts the stateless PKCE OAuth2/OIDC login flow and redirects to the IdP.
pub async fn oidc_login(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<OidcLoginQuery>,
) -> ApiResult<Redirect> {
    let oidc = state
        .auth
        .oidc
        .as_ref()
        .ok_or_else(|| ApiError::not_found("OIDC SSO is not enabled on this server"))?;
    let redirect_target = validate_redirect_target(query.redirect.as_deref())?;
    let callback_uri = infer_callback_uri(&state, &headers);
    let endpoints = oidc.resolve_endpoints().await?;
    let (code_verifier, code_challenge) = OidcClient::generate_pkce_pair()?;
    let nonce = OidcClient::generate_nonce()?;
    let state_token = oidc.encrypt_oidc_state(&OidcStatePayload {
        code_verifier,
        nonce: nonce.clone(),
        redirect_target,
        callback_uri: callback_uri.clone(),
        exp: OidcClient::state_expiry_ts(),
    })?;
    let auth_url = oidc.build_authorize_url(
        &endpoints,
        &callback_uri,
        &state_token,
        &nonce,
        &code_challenge,
    )?;
    Ok(Redirect::temporary(&auth_url))
}

/// Completes the stateless PKCE OAuth2/OIDC login callback and mints a Schedar SSO session token.
pub async fn oidc_callback(
    State(state): State<AppState>,
    Query(query): Query<OidcCallbackQuery>,
) -> Response {
    let Some(ref oidc) = state.auth.oidc else {
        return ApiError::not_found("OIDC SSO is not enabled on this server").into_response();
    };

    if let Some(err) = query.error {
        let msg = query
            .error_description
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(err);
        let target = query
            .state
            .as_deref()
            .and_then(|s| oidc.decrypt_oidc_state(s).ok())
            .map(|p| p.redirect_target)
            .unwrap_or_else(|| "/".to_string());
        return Redirect::temporary(&build_error_redirect(&target, &msg)).into_response();
    }

    let (Some(code), Some(raw_state)) = (query.code.as_deref(), query.state.as_deref()) else {
        return ApiError::bad_request("missing code or state in OIDC callback").into_response();
    };

    let state_payload = match oidc.decrypt_oidc_state(raw_state) {
        Ok(p) => p,
        Err(err) => return err.into_response(),
    };

    let result = async {
        let claims = oidc
            .exchange_code(
                code,
                &state_payload.code_verifier,
                &state_payload.callback_uri,
                &state_payload.nonce,
            )
            .await?;
        let mapped = oidc.map_claims_to_identity(&claims)?;
        let actor = format!("oidc:{}", mapped.username);
        let (token, _expires_at) =
            oidc.mint_session_token(&actor, mapped.role, &mapped.namespaces)?;
        let principal = AuthPrincipal {
            actor,
            role: mapped.role,
            namespaces: mapped.namespaces.clone(),
            auth_enabled: true,
        };
        record_audit(
            &state,
            &principal,
            None,
            "auth.oidc_login",
            "session",
            None,
            serde_json::json!({
                "role": principal.role,
                "namespaces": principal.namespaces,
                "provider": oidc.provider_name(),
            }),
        )
        .await;
        Ok::<String, ApiError>(token)
    }
    .await;

    match result {
        Ok(token) => {
            let dest = build_success_redirect(&state_payload.redirect_target, &token);
            Redirect::temporary(&dest).into_response()
        }
        Err(err) => {
            let dest = build_error_redirect(&state_payload.redirect_target, &err.to_string());
            if state_payload.redirect_target.starts_with('/') {
                Redirect::temporary(&dest).into_response()
            } else {
                // CLI loopback callers can display error cleanly from redirect too.
                Redirect::temporary(&dest).into_response()
            }
        }
    }
}

#[utoipa::path(
    post,
    path = "/api/v1/auth/oidc/exchange",
    tag = "security",
    request_body = OidcExchangeRequest,
    responses(
        (status = 200, description = "Exchanged external OIDC JWT for a Schedar session token", body = OidcExchangeResponse),
        (status = 401, description = "Invalid OIDC token"),
        (status = 403, description = "User is not mapped to any permitted role or namespace")
    )
)]
pub async fn oidc_exchange(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<OidcExchangeRequest>,
) -> ApiResult<(StatusCode, Json<OidcExchangeResponse>)> {
    let oidc = state
        .auth
        .oidc
        .as_ref()
        .ok_or_else(|| ApiError::not_found("OIDC SSO is not enabled on this server"))?;

    let raw_token = req
        .id_token
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            headers
                .get(AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|h| {
                    h.trim()
                        .strip_prefix("Bearer ")
                        .or_else(|| h.trim().strip_prefix("bearer "))
                })
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .ok_or_else(|| ApiError::bad_request("id_token or Authorization Bearer header required"))?;

    let claims = oidc.verify_external_jwt(&raw_token, None).await?;
    let mapped = oidc.map_claims_to_identity(&claims)?;
    let actor = format!("oidc:{}", mapped.username);
    let (token, expires_at) = oidc.mint_session_token(&actor, mapped.role, &mapped.namespaces)?;

    let principal = AuthPrincipal {
        actor: actor.clone(),
        role: mapped.role,
        namespaces: mapped.namespaces.clone(),
        auth_enabled: true,
    };
    record_audit(
        &state,
        &principal,
        None,
        "auth.oidc_exchange",
        "session",
        None,
        serde_json::json!({
            "role": mapped.role,
            "namespaces": mapped.namespaces,
        }),
    )
    .await;

    Ok((
        StatusCode::OK,
        Json(OidcExchangeResponse {
            token,
            actor,
            role: mapped.role,
            namespaces: mapped.namespaces,
            expires_at,
        }),
    ))
}
