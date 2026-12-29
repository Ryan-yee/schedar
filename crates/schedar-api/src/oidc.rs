//! OIDC / SSO discovery, JWKS pure-`ring` JWT verification, stateless PKCE state,
//! signed Schedar SSO session tokens, and claim-to-role / namespace mapping.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use chrono::{DateTime, Utc};
use ring::aead::{Aad, LessSafeKey, Nonce, UnboundKey, AES_256_GCM, NONCE_LEN};
use ring::hmac;
use ring::rand::{SecureRandom, SystemRandom};
use ring::signature::{
    UnparsedPublicKey, ECDSA_P256_SHA256_FIXED, ECDSA_P384_SHA384_FIXED, ED25519,
    RSA_PKCS1_2048_8192_SHA256, RSA_PKCS1_2048_8192_SHA384, RSA_PKCS1_2048_8192_SHA512,
};
use schedar_core::{constant_time_eq, normalize_namespace_scopes, Role};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;

use crate::error::ApiError;

const CLOCK_SKEW_SECS: i64 = 60;
const JWKS_CACHE_TTL: Duration = Duration::from_secs(15 * 60);
const OIDC_STATE_TTL_SECS: i64 = 600;
const SESSION_TOKEN_TYP: &str = "schedar-sso+jwt";
const SESSION_TOKEN_ISS: &str = "schedar-sso";
const DEFAULT_ROLE_CLAIM: &str = "groups";
const DEFAULT_NAMESPACE_CLAIM: &str = "groups";
const DEFAULT_USERNAME_CLAIM: &str = "email";

/// Configuration for enterprise SSO / OIDC integration.
#[derive(Clone)]
pub struct OidcConfig {
    pub issuer: String,
    pub client_id: String,
    pub client_secret: Option<String>,
    pub redirect_url: Option<String>,
    pub scopes: String,
    pub audience: Option<String>,
    pub provider_name: String,
    pub auth_url: Option<String>,
    pub token_url: Option<String>,
    pub userinfo_url: Option<String>,
    pub jwks_url: Option<String>,
    pub username_claim: String,
    pub role_claim: String,
    pub role_map: HashMap<String, Role>,
    pub default_role: Option<Role>,
    pub namespace_claim: String,
    pub namespace_map: HashMap<String, Vec<String>>,
    pub default_namespaces: Vec<String>,
    pub session_secret: String,
    pub session_ttl_secs: i64,
}

impl std::fmt::Debug for OidcConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcConfig")
            .field("issuer", &self.issuer)
            .field("client_id", &self.client_id)
            .field("provider_name", &self.provider_name)
            .field("role_claim", &self.role_claim)
            .field("namespace_claim", &self.namespace_claim)
            .finish_non_exhaustive()
    }
}

/// Parses `"group-a=admin,group-b=operator"` into a claim-value-to-role lookup table.
pub fn parse_role_map(raw: &str) -> Result<HashMap<String, Role>, String> {
    let mut map = HashMap::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let (claim_val, role_raw) = entry
            .split_once('=')
            .ok_or_else(|| format!("invalid role map entry `{entry}` (expected `claim=role`)"))?;
        let key = claim_val.trim();
        if key.is_empty() {
            return Err(format!("empty claim key in role map entry `{entry}`"));
        }
        let role: Role = role_raw
            .trim()
            .to_ascii_lowercase()
            .parse()
            .map_err(|_| format!("invalid role `{}` in role map entry `{entry}`", role_raw.trim()))?;
        map.insert(key.to_string(), role);
    }
    Ok(map)
}

/// Parses `"team-a=ns1|ns2,platform=*"` into a claim-value-to-namespaces lookup table.
pub fn parse_namespace_map(raw: &str) -> Result<HashMap<String, Vec<String>>, String> {
    let mut map = HashMap::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let (claim_val, ns_raw) = entry.split_once('=').ok_or_else(|| {
            format!("invalid namespace map entry `{entry}` (expected `claim=ns1|ns2`)")
        })?;
        let key = claim_val.trim();
        if key.is_empty() {
            return Err(format!("empty claim key in namespace map entry `{entry}`"));
        }
        let values: Vec<String> = ns_raw
            .split('|')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect();
        if values.is_empty() {
            return Err(format!(
                "namespace map entry `{entry}` must list at least one namespace or `*`"
            ));
        }
        map.insert(key.to_string(), values);
    }
    Ok(map)
}

/// Resolved OIDC provider endpoints.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OidcEndpoints {
    pub issuer: String,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    pub userinfo_endpoint: Option<String>,
    pub jwks_uri: String,
}

#[derive(Debug, Clone, Deserialize)]
struct DiscoveryDocument {
    issuer: Option<String>,
    authorization_endpoint: String,
    token_endpoint: String,
    userinfo_endpoint: Option<String>,
    jwks_uri: String,
}

/// Minimal JWK representation for RS/ES/EdDSA signature verification.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Jwk {
    pub kty: String,
    #[serde(default)]
    pub kid: Option<String>,
    #[serde(default)]
    pub alg: Option<String>,
    #[serde(default, rename = "use")]
    pub key_use: Option<String>,
    // RSA fields
    #[serde(default)]
    pub n: Option<String>,
    #[serde(default)]
    pub e: Option<String>,
    // EC / OKP fields
    #[serde(default)]
    pub crv: Option<String>,
    #[serde(default)]
    pub x: Option<String>,
    #[serde(default)]
    pub y: Option<String>,
}

/// JWKS document returned by the IdP's `jwks_uri`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JwksDocument {
    pub keys: Vec<Jwk>,
}

#[derive(Debug, Clone)]
struct JwksCache {
    doc: JwksDocument,
    fetched_at: Instant,
}

/// Encrypted stateless OAuth2/PKCE state passed through the IdP redirect round-trip.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OidcStatePayload {
    pub code_verifier: String,
    pub nonce: String,
    pub redirect_target: String,
    pub callback_uri: String,
    pub exp: i64,
}

/// Claims embedded in a signed Schedar SSO session JWT.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SsoSessionClaims {
    pub iss: String,
    pub sub: String,
    pub role: Role,
    #[serde(default)]
    pub namespaces: Vec<String>,
    pub iat: i64,
    pub exp: i64,
}

/// Identity resolved from OIDC ID token / UserInfo claims.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappedOidcIdentity {
    pub username: String,
    pub role: Role,
    /// Empty means global access across all namespaces.
    pub namespaces: Vec<String>,
}

/// Stateless OIDC client supporting discovery, JWKS caching, PKCE state encryption,
/// code exchange, and Schedar SSO session JWT signing/verification.
pub struct OidcClient {
    config: OidcConfig,
    http: reqwest::Client,
    session_key: [u8; 32],
    discovery_cache: RwLock<Option<OidcEndpoints>>,
    jwks_cache: RwLock<Option<JwksCache>>,
}

impl OidcClient {
    pub fn new(config: OidcConfig) -> Result<Self, String> {
        let issuer = config.issuer.trim().trim_end_matches('/').to_string();
        if issuer.is_empty() {
            return Err("OIDC issuer must not be empty".into());
        }
        if config.client_id.trim().is_empty() {
            return Err("OIDC client_id must not be empty".into());
        }
        if config.session_secret.trim().is_empty() {
            return Err("OIDC session_secret must not be empty".into());
        }
        let mut normalized = config;
        normalized.issuer = issuer;
        normalized.client_id = normalized.client_id.trim().to_string();
        if normalized.username_claim.trim().is_empty() {
            normalized.username_claim = DEFAULT_USERNAME_CLAIM.to_string();
        }
        if normalized.role_claim.trim().is_empty() {
            normalized.role_claim = DEFAULT_ROLE_CLAIM.to_string();
        }
        if normalized.namespace_claim.trim().is_empty() {
            normalized.namespace_claim = DEFAULT_NAMESPACE_CLAIM.to_string();
        }
        if normalized.provider_name.trim().is_empty() {
            normalized.provider_name = "SSO".to_string();
        }
        if normalized.session_ttl_secs <= 0 {
            normalized.session_ttl_secs = 28_800;
        }

        let digest = Sha256::digest(normalized.session_secret.as_bytes());
        let mut session_key = [0u8; 32];
        session_key.copy_from_slice(&digest);

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|e| format!("failed to build OIDC HTTP client: {e}"))?;

        Ok(Self {
            config: normalized,
            http,
            session_key,
            discovery_cache: RwLock::new(None),
            jwks_cache: RwLock::new(None),
        })
    }

    /// Builds an `OidcClient` pre-seeded with a static JWKS document (useful in tests and
    /// air-gapped deployments).
    pub async fn with_static_jwks(config: OidcConfig, jwks: JwksDocument) -> Result<Self, String> {
        let client = Self::new(config)?;
        {
            let mut guard = client.jwks_cache.write().await;
            *guard = Some(JwksCache {
                doc: jwks,
                fetched_at: Instant::now() + Duration::from_secs(365 * 24 * 3600),
            });
        }
        Ok(client)
    }

    pub fn config(&self) -> &OidcConfig {
        &self.config
    }

    pub fn provider_name(&self) -> &str {
        &self.config.provider_name
    }

    pub fn issuer(&self) -> &str {
        &self.config.issuer
    }

    /// Resolves OIDC endpoints from explicit config overrides or `{issuer}/.well-known/openid-configuration`.
    pub async fn resolve_endpoints(&self) -> Result<OidcEndpoints, ApiError> {
        if let (Some(auth), Some(token), Some(jwks)) = (
            self.config.auth_url.as_deref(),
            self.config.token_url.as_deref(),
            self.config.jwks_url.as_deref(),
        ) {
            return Ok(OidcEndpoints {
                issuer: self.config.issuer.clone(),
                authorization_endpoint: auth.to_string(),
                token_endpoint: token.to_string(),
                userinfo_endpoint: self.config.userinfo_url.clone(),
                jwks_uri: jwks.to_string(),
            });
        }

        if let Some(cached) = self.discovery_cache.read().await.clone() {
            return Ok(cached);
        }

        let discovery_url = format!("{}/.well-known/openid-configuration", self.config.issuer);
        let resp = self
            .http
            .get(&discovery_url)
            .header("Accept", "application/json")
            .send()
            .await
            .map_err(|e| ApiError::internal(format!("OIDC discovery request failed: {e}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            return Err(ApiError::internal(format!(
                "OIDC discovery returned HTTP {status}"
            )));
        }
        let doc: DiscoveryDocument = resp
            .json()
            .await
            .map_err(|e| ApiError::internal(format!("invalid OIDC discovery JSON: {e}")))?;

        let endpoints = OidcEndpoints {
            issuer: doc
                .issuer
                .unwrap_or_else(|| self.config.issuer.clone())
                .trim_end_matches('/')
                .to_string(),
            authorization_endpoint: self
                .config
                .auth_url
                .clone()
                .unwrap_or(doc.authorization_endpoint),
            token_endpoint: self.config.token_url.clone().unwrap_or(doc.token_endpoint),
            userinfo_endpoint: self
                .config
                .userinfo_url
                .clone()
                .or(doc.userinfo_endpoint),
            jwks_uri: self.config.jwks_url.clone().unwrap_or(doc.jwks_uri),
        };
        *self.discovery_cache.write().await = Some(endpoints.clone());
        Ok(endpoints)
    }

    async fn fetch_jwks(&self, force_refresh: bool) -> Result<JwksDocument, ApiError> {
        if !force_refresh {
            if let Some(cache) = self.jwks_cache.read().await.as_ref() {
                if Instant::now() < cache.fetched_at + JWKS_CACHE_TTL {
                    return Ok(cache.doc.clone());
                }
            }
        }
        let jwks_uri = match self.config.jwks_url.clone() {
            Some(u) => u,
            None => self.resolve_endpoints().await?.jwks_uri,
        };
        let resp = self
            .http
            .get(&jwks_uri)
            .header("Accept", "application/json")
            .send()
            .await
            .map_err(|e| ApiError::internal(format!("OIDC JWKS request failed: {e}")))?;
        if !resp.status().is_success() {
            return Err(ApiError::internal(format!(
                "OIDC JWKS endpoint returned HTTP {}",
                resp.status()
            )));
        }
        let doc: JwksDocument = resp
            .json()
            .await
            .map_err(|e| ApiError::internal(format!("invalid OIDC JWKS JSON: {e}")))?;
        *self.jwks_cache.write().await = Some(JwksCache {
            doc: doc.clone(),
            fetched_at: Instant::now(),
        });
        Ok(doc)
    }

    /// Verifies an external IdP JWT against cached JWKS (refreshing once if `kid` is missing).
    pub async fn verify_external_jwt(
        &self,
        token: &str,
        expected_nonce: Option<&str>,
    ) -> Result<serde_json::Value, ApiError> {
        let now = Utc::now().timestamp();
        let expected_aud = self
            .config
            .audience
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or(Some(self.config.client_id.as_str()));

        let jwks = self.fetch_jwks(false).await?;
        match verify_jwt_with_jwks_inner(
            token,
            &jwks,
            &self.config.issuer,
            expected_aud,
            expected_nonce,
            now,
        ) {
            Ok(claims) => Ok(claims),
            Err(JwtVerifyError::UnknownKid) => {
                // Retry once after refreshing JWKS to handle IdP key rotation.
                let refreshed = self.fetch_jwks(true).await?;
                verify_jwt_with_jwks_inner(
                    token,
                    &refreshed,
                    &self.config.issuer,
                    expected_aud,
                    expected_nonce,
                    now,
                )
                .map_err(JwtVerifyError::into_api_error)
            }
            Err(err) => Err(err.into_api_error()),
        }
    }

    /// Generates a cryptographically random PKCE `(code_verifier, code_challenge_s256)`.
    pub fn generate_pkce_pair() -> Result<(String, String), ApiError> {
        let rng = SystemRandom::new();
        let mut raw = [0u8; 32];
        rng.fill(&mut raw)
            .map_err(|_| ApiError::internal("failed to generate PKCE verifier"))?;
        let verifier = URL_SAFE_NO_PAD.encode(raw);
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        Ok((verifier, challenge))
    }

    /// Generates a random nonce for OIDC ID token replay protection.
    pub fn generate_nonce() -> Result<String, ApiError> {
        let rng = SystemRandom::new();
        let mut raw = [0u8; 16];
        rng.fill(&mut raw)
            .map_err(|_| ApiError::internal("failed to generate OIDC nonce"))?;
        Ok(URL_SAFE_NO_PAD.encode(raw))
    }

    /// Builds the IdP authorization URL for PKCE code flow.
    pub fn build_authorize_url(
        &self,
        endpoints: &OidcEndpoints,
        callback_uri: &str,
        state: &str,
        nonce: &str,
        code_challenge: &str,
    ) -> Result<String, ApiError> {
        let mut url = url::Url::parse(&endpoints.authorization_endpoint)
            .map_err(|e| ApiError::internal(format!("invalid OIDC authorization URL: {e}")))?;
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &self.config.client_id)
            .append_pair("redirect_uri", callback_uri)
            .append_pair("scope", &self.config.scopes)
            .append_pair("state", state)
            .append_pair("nonce", nonce)
            .append_pair("code_challenge", code_challenge)
            .append_pair("code_challenge_method", "S256");
        Ok(url.to_string())
    }

    /// Encrypts stateless PKCE state with AES-256-GCM under the derived session key.
    pub fn encrypt_oidc_state(&self, payload: &OidcStatePayload) -> Result<String, ApiError> {
        let mut buf = serde_json::to_vec(payload)
            .map_err(|e| ApiError::internal(format!("failed to serialize OIDC state: {e}")))?;
        let rng = SystemRandom::new();
        let mut nonce_bytes = [0u8; NONCE_LEN];
        rng.fill(&mut nonce_bytes)
            .map_err(|_| ApiError::internal("failed to generate OIDC state nonce"))?;
        let unbound = UnboundKey::new(&AES_256_GCM, &self.session_key)
            .map_err(|_| ApiError::internal("failed to init OIDC state cipher"))?;
        let key = LessSafeKey::new(unbound);
        key.seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce_bytes),
            Aad::from(b"schedar-oidc-state"),
            &mut buf,
        )
        .map_err(|_| ApiError::internal("failed to encrypt OIDC state"))?;
        let mut combined = Vec::with_capacity(NONCE_LEN + buf.len());
        combined.extend_from_slice(&nonce_bytes);
        combined.extend_from_slice(&buf);
        Ok(URL_SAFE_NO_PAD.encode(combined))
    }

    /// Decrypts and validates expiration of a stateless PKCE state token.
    pub fn decrypt_oidc_state(&self, raw_state: &str) -> Result<OidcStatePayload, ApiError> {
        let combined = URL_SAFE_NO_PAD
            .decode(raw_state.trim())
            .map_err(|_| ApiError::unauthorized("invalid OIDC state encoding"))?;
        if combined.len() <= NONCE_LEN {
            return Err(ApiError::unauthorized("invalid OIDC state length"));
        }
        let nonce_bytes: [u8; NONCE_LEN] = combined[..NONCE_LEN]
            .try_into()
            .map_err(|_| ApiError::unauthorized("invalid OIDC state nonce"))?;
        let mut ciphertext = combined[NONCE_LEN..].to_vec();
        let unbound = UnboundKey::new(&AES_256_GCM, &self.session_key)
            .map_err(|_| ApiError::internal("failed to init OIDC state cipher"))?;
        let key = LessSafeKey::new(unbound);
        let plain = key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce_bytes),
                Aad::from(b"schedar-oidc-state"),
                &mut ciphertext,
            )
            .map_err(|_| ApiError::unauthorized("OIDC state verification failed"))?;
        let payload: OidcStatePayload = serde_json::from_slice(plain)
            .map_err(|_| ApiError::unauthorized("invalid OIDC state payload"))?;
        if payload.exp < Utc::now().timestamp() {
            return Err(ApiError::unauthorized("OIDC login state expired"));
        }
        Ok(payload)
    }

    /// Exchanges an authorization code for tokens, verifies `id_token`, and merges UserInfo claims.
    pub async fn exchange_code(
        &self,
        code: &str,
        code_verifier: &str,
        redirect_uri: &str,
        expected_nonce: &str,
    ) -> Result<serde_json::Value, ApiError> {
        let endpoints = self.resolve_endpoints().await?;
        let mut form = vec![
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", redirect_uri),
            ("client_id", self.config.client_id.as_str()),
            ("code_verifier", code_verifier),
        ];
        if let Some(ref secret) = self.config.client_secret {
            if !secret.is_empty() {
                form.push(("client_secret", secret.as_str()));
            }
        }
        let resp = self
            .http
            .post(&endpoints.token_endpoint)
            .header("Accept", "application/json")
            .form(&form)
            .send()
            .await
            .map_err(|e| ApiError::unauthorized(format!("OIDC token exchange failed: {e}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            tracing::warn!(status = %status, body = %body, "OIDC token endpoint rejected code");
            return Err(ApiError::unauthorized(format!(
                "OIDC token endpoint returned HTTP {status}"
            )));
        }
        let token_json: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| ApiError::unauthorized(format!("invalid OIDC token JSON: {e}")))?;

        let mut merged_claims = if let Some(id_token) =
            token_json.get("id_token").and_then(|v| v.as_str())
        {
            self.verify_external_jwt(id_token, Some(expected_nonce))
                .await?
        } else {
            serde_json::json!({})
        };

        if let (Some(access_token), Some(userinfo_url)) = (
            token_json.get("access_token").and_then(|v| v.as_str()),
            endpoints.userinfo_endpoint.as_deref(),
        ) {
            if let Ok(ui_resp) = self
                .http
                .get(userinfo_url)
                .bearer_auth(access_token)
                .header("Accept", "application/json")
                .send()
                .await
            {
                if ui_resp.status().is_success() {
                    if let Ok(serde_json::Value::Object(ui_map)) = ui_resp.json().await {
                        if let serde_json::Value::Object(ref mut base) = merged_claims {
                            for (k, v) in ui_map {
                                base.entry(k).or_insert(v);
                            }
                        }
                    }
                }
            }
        }

        if merged_claims.as_object().is_none_or(|m| m.is_empty()) {
            return Err(ApiError::unauthorized(
                "OIDC provider returned neither a verifiable id_token nor userinfo claims",
            ));
        }
        Ok(merged_claims)
    }

    /// Mints a signed HS256 Schedar SSO session JWT.
    pub fn mint_session_token(
        &self,
        actor: &str,
        role: Role,
        namespaces: &[String],
    ) -> Result<(String, DateTime<Utc>), ApiError> {
        let now = Utc::now().timestamp();
        let exp = now.saturating_add(self.config.session_ttl_secs);
        let header = serde_json::json!({
            "alg": "HS256",
            "typ": SESSION_TOKEN_TYP,
        });
        let claims = SsoSessionClaims {
            iss: SESSION_TOKEN_ISS.to_string(),
            sub: actor.to_string(),
            role,
            namespaces: normalize_namespace_scopes(namespaces),
            iat: now,
            exp,
        };
        let h = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&header)
                .map_err(|e| ApiError::internal(format!("failed to encode session header: {e}")))?,
        );
        let p = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&claims)
                .map_err(|e| ApiError::internal(format!("failed to encode session claims: {e}")))?,
        );
        let signing_input = format!("{h}.{p}");
        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.session_key);
        let sig = hmac::sign(&key, signing_input.as_bytes());
        let token = format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()));
        let exp_dt = DateTime::from_timestamp(exp, 0).unwrap_or_else(Utc::now);
        Ok((token, exp_dt))
    }

    /// Verifies a Schedar SSO session JWT.
    /// Returns `Ok(None)` if the token is not a `schedar-sso+jwt` token (allowing callers to
    /// fall through to external IdP JWT verification).
    pub fn verify_session_token(&self, token: &str) -> Result<Option<SsoSessionClaims>, ApiError> {
        let parts: Vec<&str> = token.split('.').collect();
        if parts.len() != 3 {
            return Ok(None);
        }
        let Ok(header_bytes) = URL_SAFE_NO_PAD.decode(parts[0]) else {
            return Ok(None);
        };
        let Ok(header_val) = serde_json::from_slice::<serde_json::Value>(&header_bytes) else {
            return Ok(None);
        };
        if header_val.get("typ").and_then(|v| v.as_str()) != Some(SESSION_TOKEN_TYP) {
            return Ok(None);
        }
        if header_val.get("alg").and_then(|v| v.as_str()) != Some("HS256") {
            return Err(ApiError::unauthorized("unsupported SSO session algorithm"));
        }

        let signing_input = format!("{}.{}", parts[0], parts[1]);
        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.session_key);
        let expected = URL_SAFE_NO_PAD.encode(hmac::sign(&key, signing_input.as_bytes()).as_ref());
        if !constant_time_eq(&expected, parts[2]) {
            return Err(ApiError::unauthorized("invalid SSO session signature"));
        }

        let payload_bytes = URL_SAFE_NO_PAD
            .decode(parts[1])
            .map_err(|_| ApiError::unauthorized("invalid SSO session payload encoding"))?;
        let claims: SsoSessionClaims = serde_json::from_slice(&payload_bytes)
            .map_err(|_| ApiError::unauthorized("invalid SSO session claims"))?;
        if claims.iss != SESSION_TOKEN_ISS {
            return Err(ApiError::unauthorized("invalid SSO session issuer"));
        }
        if claims.exp + CLOCK_SKEW_SECS < Utc::now().timestamp() {
            return Err(ApiError::unauthorized("SSO session expired"));
        }
        Ok(Some(claims))
    }

    /// Maps verified OIDC claims to a Schedar username, RBAC role, and namespace scopes.
    /// Fails closed (`403 Forbidden`) when role or configured namespace restrictions do not match.
    pub fn map_claims_to_identity(
        &self,
        claims: &serde_json::Value,
    ) -> Result<MappedOidcIdentity, ApiError> {
        let username = [
            self.config.username_claim.as_str(),
            "preferred_username",
            "name",
            "sub",
        ]
        .into_iter()
        .find_map(|path| extract_claim_values(claims, path).into_iter().next())
        .unwrap_or_else(|| "sso-user".to_string());

        let role_claim_values = extract_claim_values(claims, &self.config.role_claim);
        let mut mapped_role: Option<Role> = None;
        for val in &role_claim_values {
            if let Some(&candidate) = self.config.role_map.get(val) {
                mapped_role = match mapped_role {
                    Some(cur) if cur.rank() >= candidate.rank() => Some(cur),
                    _ => Some(candidate),
                };
            }
        }
        let role = mapped_role.or(self.config.default_role).ok_or_else(|| {
            ApiError::forbidden(format!(
                "OIDC user `{username}` is not mapped to any Schedar role"
            ))
        })?;

        let ns_claim_values = extract_claim_values(claims, &self.config.namespace_claim);
        let namespaces = if !self.config.namespace_map.is_empty() {
            let mut matched = Vec::new();
            let mut saw_wildcard = false;
            for val in &ns_claim_values {
                if let Some(mapped) = self.config.namespace_map.get(val) {
                    if mapped.iter().any(|n| n.trim() == "*") {
                        saw_wildcard = true;
                        break;
                    }
                    matched.extend(mapped.iter().cloned());
                }
            }
            if saw_wildcard {
                Vec::new()
            } else if !matched.is_empty() {
                normalize_namespace_scopes(&matched)
            } else if !self.config.default_namespaces.is_empty() {
                normalize_namespace_scopes(&self.config.default_namespaces)
            } else {
                return Err(ApiError::forbidden(format!(
                    "OIDC user `{username}` is not authorized for any namespace"
                )));
            }
        } else if !self.config.default_namespaces.is_empty() {
            if self.config.namespace_claim != DEFAULT_NAMESPACE_CLAIM && !ns_claim_values.is_empty()
            {
                normalize_namespace_scopes(&ns_claim_values)
            } else {
                normalize_namespace_scopes(&self.config.default_namespaces)
            }
        } else if self.config.namespace_claim != DEFAULT_NAMESPACE_CLAIM {
            if ns_claim_values.is_empty() {
                return Err(ApiError::forbidden(format!(
                    "OIDC user `{username}` is missing namespace claim `{}`",
                    self.config.namespace_claim
                )));
            }
            normalize_namespace_scopes(&ns_claim_values)
        } else {
            // No namespace restrictions configured -> global scope.
            Vec::new()
        };

        Ok(MappedOidcIdentity {
            username,
            role,
            namespaces,
        })
    }

    pub fn state_expiry_ts() -> i64 {
        Utc::now().timestamp() + OIDC_STATE_TTL_SECS
    }
}

/// Validates a post-login redirect target, allowing only same-origin relative paths
/// (`/foo`, not `//evil.com`) or loopback CLI callback URLs (`http://127.0.0.1:<port>/...`
/// / `http://localhost:<port>/...`).
pub fn validate_redirect_target(raw: Option<&str>) -> Result<String, ApiError> {
    let target = raw.map(str::trim).filter(|s| !s.is_empty()).unwrap_or("/");
    if target.contains('\r') || target.contains('\n') {
        return Err(ApiError::bad_request("redirect target contains newlines"));
    }
    if target.starts_with('/') && !target.starts_with("//") {
        return Ok(target.to_string());
    }
    if let Ok(parsed) = url::Url::parse(target) {
        if parsed.scheme() == "http" {
            if let Some(host) = parsed.host_str() {
                if host == "127.0.0.1" || host == "localhost" {
                    return Ok(target.to_string());
                }
            }
        }
    }
    Err(ApiError::bad_request(
        "redirect target must be a relative path or http://127.0.0.1 / http://localhost loopback URL",
    ))
}

/// Extracts string values from a dotted JSON claim path (e.g. `"realm_access.roles"`).
pub fn extract_claim_values(claims: &serde_json::Value, path: &str) -> Vec<String> {
    let mut cur = claims;
    for segment in path.split('.').filter(|s| !s.is_empty()) {
        match cur.get(segment) {
            Some(next) => cur = next,
            None => return Vec::new(),
        }
    }
    match cur {
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Vec::new()
            } else {
                vec![trimmed.to_string()]
            }
        }
        serde_json::Value::Array(items) => items
            .iter()
            .filter_map(|item| item.as_str().map(str::trim).filter(|s| !s.is_empty()))
            .map(ToOwned::to_owned)
            .collect(),
        _ => Vec::new(),
    }
}

#[derive(Debug)]
enum JwtVerifyError {
    UnknownKid,
    Unauthorized(String),
}

impl JwtVerifyError {
    fn into_api_error(self) -> ApiError {
        match self {
            Self::UnknownKid => ApiError::unauthorized("JWT signing key id (kid) not found in JWKS"),
            Self::Unauthorized(msg) => ApiError::unauthorized(msg),
        }
    }
}

/// Verifies a JWT signature and standard OIDC claims (`iss`, `aud`, `exp`, `nbf`, `nonce`)
/// against a JWKS document using pure `ring` primitives.
pub fn verify_jwt_with_jwks(
    token: &str,
    jwks: &JwksDocument,
    expected_issuer: &str,
    expected_audience: Option<&str>,
    expected_nonce: Option<&str>,
    now_secs: i64,
) -> Result<serde_json::Value, ApiError> {
    verify_jwt_with_jwks_inner(
        token,
        jwks,
        expected_issuer,
        expected_audience,
        expected_nonce,
        now_secs,
    )
    .map_err(JwtVerifyError::into_api_error)
}

fn verify_jwt_with_jwks_inner(
    token: &str,
    jwks: &JwksDocument,
    expected_issuer: &str,
    expected_audience: Option<&str>,
    expected_nonce: Option<&str>,
    now_secs: i64,
) -> Result<serde_json::Value, JwtVerifyError> {
    let parts: Vec<&str> = token.split('.').collect();
    if parts.len() != 3 {
        return Err(JwtVerifyError::Unauthorized("malformed JWT".into()));
    }
    let header_bytes = URL_SAFE_NO_PAD
        .decode(parts[0])
        .map_err(|_| JwtVerifyError::Unauthorized("invalid JWT header encoding".into()))?;
    let header: serde_json::Value = serde_json::from_slice(&header_bytes)
        .map_err(|_| JwtVerifyError::Unauthorized("invalid JWT header JSON".into()))?;
    let alg = header
        .get("alg")
        .and_then(|v| v.as_str())
        .ok_or_else(|| JwtVerifyError::Unauthorized("JWT missing alg header".into()))?;
    let kid = header.get("kid").and_then(|v| v.as_str());

    let sig_bytes = URL_SAFE_NO_PAD
        .decode(parts[2])
        .map_err(|_| JwtVerifyError::Unauthorized("invalid JWT signature encoding".into()))?;
    let signing_input = format!("{}.{}", parts[0], parts[1]);

    let candidates: Vec<&Jwk> = match kid {
        Some(target_kid) => {
            let matched: Vec<&Jwk> = jwks
                .keys
                .iter()
                .filter(|k| k.kid.as_deref() == Some(target_kid))
                .collect();
            if matched.is_empty() {
                return Err(JwtVerifyError::UnknownKid);
            }
            matched
        }
        None => jwks.keys.iter().collect(),
    };

    let mut verified = false;
    for jwk in candidates {
        if jwk.key_use.as_deref().is_some_and(|u| u != "sig") {
            continue;
        }
        if verify_jwk_signature(alg, jwk, signing_input.as_bytes(), &sig_bytes) {
            verified = true;
            break;
        }
    }
    if !verified {
        return Err(JwtVerifyError::Unauthorized(
            "JWT signature verification failed".into(),
        ));
    }

    let payload_bytes = URL_SAFE_NO_PAD
        .decode(parts[1])
        .map_err(|_| JwtVerifyError::Unauthorized("invalid JWT payload encoding".into()))?;
    let claims: serde_json::Value = serde_json::from_slice(&payload_bytes)
        .map_err(|_| JwtVerifyError::Unauthorized("invalid JWT payload JSON".into()))?;

    let iss = claims
        .get("iss")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim_end_matches('/');
    if iss != expected_issuer.trim_end_matches('/') {
        return Err(JwtVerifyError::Unauthorized(format!(
            "JWT issuer mismatch: expected `{expected_issuer}`, got `{iss}`"
        )));
    }

    if let Some(exp) = claims.get("exp").and_then(|v| v.as_i64()) {
        if exp + CLOCK_SKEW_SECS < now_secs {
            return Err(JwtVerifyError::Unauthorized("JWT expired".into()));
        }
    } else {
        return Err(JwtVerifyError::Unauthorized(
            "JWT missing exp claim".into(),
        ));
    }

    if let Some(nbf) = claims.get("nbf").and_then(|v| v.as_i64()) {
        if nbf - CLOCK_SKEW_SECS > now_secs {
            return Err(JwtVerifyError::Unauthorized("JWT not yet valid".into()));
        }
    }

    if let Some(expected_aud) = expected_audience.map(str::trim).filter(|s| !s.is_empty()) {
        let aud_match = match claims.get("aud") {
            Some(serde_json::Value::String(a)) => a == expected_aud,
            Some(serde_json::Value::Array(arr)) => {
                arr.iter().any(|v| v.as_str() == Some(expected_aud))
            }
            _ => false,
        };
        if !aud_match {
            return Err(JwtVerifyError::Unauthorized(
                "JWT audience mismatch".into(),
            ));
        }
    }

    if let Some(expected) = expected_nonce.map(str::trim).filter(|s| !s.is_empty()) {
        let actual = claims.get("nonce").and_then(|v| v.as_str()).unwrap_or("");
        if !constant_time_eq(expected, actual) {
            return Err(JwtVerifyError::Unauthorized("JWT nonce mismatch".into()));
        }
    }

    Ok(claims)
}

fn verify_jwk_signature(alg: &str, jwk: &Jwk, message: &[u8], signature: &[u8]) -> bool {
    match alg {
        "EdDSA" if jwk.kty == "OKP" && jwk.crv.as_deref() == Some("Ed25519") => {
            let Some(x_b64) = jwk.x.as_deref() else {
                return false;
            };
            let Ok(x) = URL_SAFE_NO_PAD.decode(x_b64) else {
                return false;
            };
            UnparsedPublicKey::new(&ED25519, x)
                .verify(message, signature)
                .is_ok()
        }
        "ES256" if jwk.kty == "EC" && jwk.crv.as_deref() == Some("P-256") => {
            let (Some(x_b64), Some(y_b64)) = (jwk.x.as_deref(), jwk.y.as_deref()) else {
                return false;
            };
            let (Ok(x), Ok(y)) = (URL_SAFE_NO_PAD.decode(x_b64), URL_SAFE_NO_PAD.decode(y_b64))
            else {
                return false;
            };
            if x.len() != 32 || y.len() != 32 {
                return false;
            }
            let mut point = Vec::with_capacity(65);
            point.push(0x04);
            point.extend_from_slice(&x);
            point.extend_from_slice(&y);
            UnparsedPublicKey::new(&ECDSA_P256_SHA256_FIXED, point)
                .verify(message, signature)
                .is_ok()
        }
        "ES384" if jwk.kty == "EC" && jwk.crv.as_deref() == Some("P-384") => {
            let (Some(x_b64), Some(y_b64)) = (jwk.x.as_deref(), jwk.y.as_deref()) else {
                return false;
            };
            let (Ok(x), Ok(y)) = (URL_SAFE_NO_PAD.decode(x_b64), URL_SAFE_NO_PAD.decode(y_b64))
            else {
                return false;
            };
            if x.len() != 48 || y.len() != 48 {
                return false;
            }
            let mut point = Vec::with_capacity(97);
            point.push(0x04);
            point.extend_from_slice(&x);
            point.extend_from_slice(&y);
            UnparsedPublicKey::new(&ECDSA_P384_SHA384_FIXED, point)
                .verify(message, signature)
                .is_ok()
        }
        "RS256" | "RS384" | "RS512" if jwk.kty == "RSA" => {
            let (Some(n_b64), Some(e_b64)) = (jwk.n.as_deref(), jwk.e.as_deref()) else {
                return false;
            };
            let (Ok(n), Ok(e)) = (URL_SAFE_NO_PAD.decode(n_b64), URL_SAFE_NO_PAD.decode(e_b64))
            else {
                return false;
            };
            let spki_der = encode_rsa_public_key_der(&n, &e);
            let verifier = match alg {
                "RS256" => &RSA_PKCS1_2048_8192_SHA256,
                "RS384" => &RSA_PKCS1_2048_8192_SHA384,
                _ => &RSA_PKCS1_2048_8192_SHA512,
            };
            UnparsedPublicKey::new(verifier, spki_der)
                .verify(message, signature)
                .is_ok()
        }
        _ => false,
    }
}

/// DER-encodes an RSA public key `(modulus, exponent)` as PKCS#1 `RSAPublicKey` (accepted by `ring`).
fn encode_rsa_public_key_der(n: &[u8], e: &[u8]) -> Vec<u8> {
    fn push_der_len(out: &mut Vec<u8>, len: usize) {
        if len < 0x80 {
            out.push(len as u8);
        } else {
            let mut bytes = len.to_be_bytes();
            let first = bytes.iter().position(|&b| b != 0).unwrap_or(bytes.len() - 1);
            let tail = &mut bytes[first..];
            out.push(0x80 | tail.len() as u8);
            out.extend_from_slice(tail);
        }
    }
    fn push_der_int(out: &mut Vec<u8>, raw: &[u8]) {
        let stripped = match raw.iter().position(|&b| b != 0) {
            Some(idx) => &raw[idx..],
            None => &[0],
        };
        let needs_pad = stripped[0] & 0x80 != 0;
        out.push(0x02);
        push_der_len(out, stripped.len() + usize::from(needs_pad));
        if needs_pad {
            out.push(0x00);
        }
        out.extend_from_slice(stripped);
    }

    let mut body = Vec::with_capacity(n.len() + e.len() + 16);
    push_der_int(&mut body, n);
    push_der_int(&mut body, e);

    let mut seq = Vec::with_capacity(body.len() + 8);
    seq.push(0x30);
    push_der_len(&mut seq, body.len());
    seq.extend_from_slice(&body);
    seq
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::{EcdsaKeyPair, Ed25519KeyPair, KeyPair, ECDSA_P256_SHA256_FIXED_SIGNING};

    fn test_oidc_config() -> OidcConfig {
        OidcConfig {
            issuer: "https://idp.example.com/realms/schedar".into(),
            client_id: "schedar-web".into(),
            client_secret: None,
            redirect_url: None,
            scopes: "openid profile email".into(),
            audience: Some("schedar-web".into()),
            provider_name: "Keycloak".into(),
            auth_url: None,
            token_url: None,
            userinfo_url: None,
            jwks_url: None,
            username_claim: "email".into(),
            role_claim: "realm_access.roles".into(),
            role_map: parse_role_map("schedar-admin=admin,schedar-op=operator,schedar-view=viewer")
                .unwrap(),
            default_role: None,
            namespace_claim: "groups".into(),
            namespace_map: parse_namespace_map("team-a=ns-a|ns-shared,platform=*").unwrap(),
            default_namespaces: vec![],
            session_secret: "super-secret-session-signing-key".into(),
            session_ttl_secs: 3600,
        }
    }

    fn sign_ed25519_jwt(
        kp: &Ed25519KeyPair,
        kid: &str,
        claims: &serde_json::Value,
    ) -> String {
        let header = serde_json::json!({ "alg": "EdDSA", "typ": "JWT", "kid": kid });
        let h = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&header).unwrap());
        let p = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap());
        let input = format!("{h}.{p}");
        let sig = kp.sign(input.as_bytes());
        format!("{input}.{}", URL_SAFE_NO_PAD.encode(sig.as_ref()))
    }

    #[test]
    fn verifies_ed25519_and_es256_jwts_and_rejects_invalid() {
        let rng = SystemRandom::new();
        let now = Utc::now().timestamp();

        // Ed25519 key pair
        let ed_pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
        let ed_kp = Ed25519KeyPair::from_pkcs8(ed_pkcs8.as_ref()).unwrap();
        let ed_jwk = Jwk {
            kty: "OKP".into(),
            kid: Some("ed-1".into()),
            alg: Some("EdDSA".into()),
            key_use: Some("sig".into()),
            n: None,
            e: None,
            crv: Some("Ed25519".into()),
            x: Some(URL_SAFE_NO_PAD.encode(ed_kp.public_key().as_ref())),
            y: None,
        };

        // ES256 (P-256) key pair
        let ec_pkcs8 =
            EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &rng).unwrap();
        let ec_kp =
            EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, ec_pkcs8.as_ref(), &rng)
                .unwrap();
        let pub_bytes = ec_kp.public_key().as_ref();
        assert_eq!(pub_bytes[0], 0x04);
        let ec_jwk = Jwk {
            kty: "EC".into(),
            kid: Some("ec-1".into()),
            alg: Some("ES256".into()),
            key_use: Some("sig".into()),
            n: None,
            e: None,
            crv: Some("P-256".into()),
            x: Some(URL_SAFE_NO_PAD.encode(&pub_bytes[1..33])),
            y: Some(URL_SAFE_NO_PAD.encode(&pub_bytes[33..65])),
        };

        let jwks = JwksDocument {
            keys: vec![ed_jwk, ec_jwk],
        };

        let valid_claims = serde_json::json!({
            "iss": "https://idp.example.com/realms/schedar",
            "aud": ["schedar-web", "account"],
            "sub": "user-123",
            "email": "alice@example.com",
            "nonce": "n-1",
            "exp": now + 300,
            "iat": now,
        });
        let ed_tok = sign_ed25519_jwt(&ed_kp, "ed-1", &valid_claims);
        let verified = verify_jwt_with_jwks(
            &ed_tok,
            &jwks,
            "https://idp.example.com/realms/schedar",
            Some("schedar-web"),
            Some("n-1"),
            now,
        )
        .unwrap();
        assert_eq!(verified["email"], "alice@example.com");

        // ES256 sign & verify
        let ec_header = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&serde_json::json!({"alg": "ES256", "kid": "ec-1"})).unwrap(),
        );
        let ec_payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&valid_claims).unwrap());
        let ec_input = format!("{ec_header}.{ec_payload}");
        let ec_sig = ec_kp.sign(&rng, ec_input.as_bytes()).unwrap();
        let ec_tok = format!("{ec_input}.{}", URL_SAFE_NO_PAD.encode(ec_sig.as_ref()));
        assert!(verify_jwt_with_jwks(
            &ec_tok,
            &jwks,
            "https://idp.example.com/realms/schedar",
            Some("schedar-web"),
            None,
            now
        )
        .is_ok());

        // Reject wrong issuer, wrong audience, expired, wrong nonce, tampered sig.
        assert!(verify_jwt_with_jwks(
            &ed_tok,
            &jwks,
            "https://other.example.com",
            Some("schedar-web"),
            None,
            now
        )
        .is_err());
        assert!(verify_jwt_with_jwks(
            &ed_tok,
            &jwks,
            "https://idp.example.com/realms/schedar",
            Some("other-client"),
            None,
            now
        )
        .is_err());
        assert!(verify_jwt_with_jwks(
            &ed_tok,
            &jwks,
            "https://idp.example.com/realms/schedar",
            Some("schedar-web"),
            Some("wrong-nonce"),
            now
        )
        .is_err());
        let mut expired_claims = valid_claims.clone();
        expired_claims["exp"] = serde_json::json!(now - 120);
        let expired_tok = sign_ed25519_jwt(&ed_kp, "ed-1", &expired_claims);
        assert!(verify_jwt_with_jwks(
            &expired_tok,
            &jwks,
            "https://idp.example.com/realms/schedar",
            Some("schedar-web"),
            None,
            now
        )
        .is_err());
        let tampered = format!("{ed_tok}x");
        assert!(verify_jwt_with_jwks(
            &tampered,
            &jwks,
            "https://idp.example.com/realms/schedar",
            Some("schedar-web"),
            None,
            now
        )
        .is_err());
    }

    #[test]
    fn state_encryption_session_jwt_and_redirect_validation() {
        let client = OidcClient::new(test_oidc_config()).unwrap();

        // PKCE state round-trip
        let state_payload = OidcStatePayload {
            code_verifier: "verifier-123".into(),
            nonce: "nonce-abc".into(),
            redirect_target: "/#security".into(),
            callback_uri: "http://127.0.0.1:8080/api/v1/auth/oidc/callback".into(),
            exp: OidcClient::state_expiry_ts(),
        };
        let sealed = client.encrypt_oidc_state(&state_payload).unwrap();
        let opened = client.decrypt_oidc_state(&sealed).unwrap();
        assert_eq!(opened.code_verifier, "verifier-123");
        assert_eq!(opened.nonce, "nonce-abc");
        assert_eq!(opened.redirect_target, "/#security");
        assert!(client.decrypt_oidc_state(&format!("{sealed}A")).is_err());

        // Session JWT mint & verify
        let (tok, _exp) = client
            .mint_session_token("oidc:alice@example.com", Role::Operator, &["ns-a".into()])
            .unwrap();
        let claims = client.verify_session_token(&tok).unwrap().unwrap();
        assert_eq!(claims.sub, "oidc:alice@example.com");
        assert_eq!(claims.role, Role::Operator);
        assert_eq!(claims.namespaces, vec!["ns-a"]);

        // Non-SSO JWT returns Ok(None) so caller falls through to external JWKS verification.
        let fake_ext = format!(
            "{}.{}.sig",
            URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","typ":"JWT"}"#),
            URL_SAFE_NO_PAD.encode(br#"{"sub":"x"}"#)
        );
        assert!(client.verify_session_token(&fake_ext).unwrap().is_none());

        // Open-redirect protection
        assert_eq!(validate_redirect_target(None).unwrap(), "/");
        assert_eq!(validate_redirect_target(Some("/#jobs")).unwrap(), "/#jobs");
        assert!(validate_redirect_target(Some("http://127.0.0.1:54321/callback")).is_ok());
        assert!(validate_redirect_target(Some("http://localhost:9999/cb")).is_ok());
        assert!(validate_redirect_target(Some("https://evil.example.com/steal")).is_err());
        assert!(validate_redirect_target(Some("//evil.example.com")).is_err());
    }

    #[test]
    fn claim_to_role_and_namespace_mapping_fails_closed() {
        let client = OidcClient::new(test_oidc_config()).unwrap();

        // Keycloak dotted claim + team-a namespace mapping
        let mapped = client
            .map_claims_to_identity(&serde_json::json!({
                "email": "bob@example.com",
                "realm_access": { "roles": ["schedar-view", "schedar-op"] },
                "groups": ["team-a"],
            }))
            .unwrap();
        assert_eq!(mapped.username, "bob@example.com");
        assert_eq!(mapped.role, Role::Operator); // highest rank wins
        assert_eq!(mapped.namespaces, vec!["ns-a", "ns-shared"]);

        // Wildcard platform group grants global access
        let plat = client
            .map_claims_to_identity(&serde_json::json!({
                "preferred_username": "sre",
                "realm_access": { "roles": ["schedar-admin"] },
                "groups": ["team-a", "platform"],
            }))
            .unwrap();
        assert_eq!(plat.role, Role::Admin);
        assert!(plat.namespaces.is_empty());

        // Unmapped role fails closed (403)
        assert!(client
            .map_claims_to_identity(&serde_json::json!({
                "email": "nobody@example.com",
                "realm_access": { "roles": ["other"] },
                "groups": ["team-a"],
            }))
            .is_err());

        // Unmapped namespace fails closed (403)
        assert!(client
            .map_claims_to_identity(&serde_json::json!({
                "email": "nogroup@example.com",
                "realm_access": { "roles": ["schedar-view"] },
                "groups": ["unknown-team"],
            }))
            .is_err());
    }
}
