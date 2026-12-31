//! `schedar rotate-key` subcommand for online secret re-encryption across master key versions.

use anyhow::{bail, Context as _, Result};
use schedar_core::{secret_aad, EnvelopeCiphertext, MasterKeyRing, Role};
use schedar_storage::{NewAuditLog, RotateSecretCiphertext, SecretStore};

use super::connect_and_migrate;
use crate::cli::{normalize_optional_token, RotateKeyArgs};

/// Summary returned after an online key-rotation run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RotateKeyReport {
    pub target_version: i32,
    pub scanned: u64,
    pub rotated: u64,
    pub skipped_concurrent: u64,
    pub dry_run: bool,
}

/// Re-encrypts all secrets whose `key_version != target_version` using optimistic concurrency
/// (`WHERE id = ... AND key_version = ...`). Even when `dry_run` is `true`, every candidate
/// secret is decrypted and re-encrypted in memory to verify integrity before live rotation.
pub async fn rotate_secrets_in_storage(
    storage: &dyn SecretStore,
    ring: &MasterKeyRing,
    target_version: i32,
    batch_size: i64,
    dry_run: bool,
) -> Result<RotateKeyReport> {
    if ring.get(target_version).is_none() {
        bail!(
            "target key version v{target_version} is not present in master key ring (available: {:?})",
            ring.versions()
        );
    }
    let batch = batch_size.clamp(1, 500);
    let mut cursor = None;
    let mut report = RotateKeyReport {
        target_version,
        scanned: 0,
        rotated: 0,
        skipped_concurrent: 0,
        dry_run,
    };

    loop {
        let records = storage
            .list_secrets_for_rotation(target_version, cursor, batch)
            .await
            .context("failed to query secrets for key rotation")?;
        if records.is_empty() {
            break;
        }
        let fetched = records.len() as i64;
        for rec in records {
            cursor = Some(rec.metadata.id);
            report.scanned += 1;

            let aad = secret_aad(rec.metadata.namespace_id, &rec.metadata.name);
            let old_enc = EnvelopeCiphertext {
                key_version: rec.metadata.key_version,
                encrypted_dek: rec.encrypted_dek,
                dek_nonce: rec.dek_nonce,
                ciphertext: rec.ciphertext,
                data_nonce: rec.data_nonce,
            };
            let new_enc = ring
                .reencrypt(target_version, &aad, &old_enc)
                .with_context(|| {
                    format!(
                        "failed to re-encrypt secret `{}` (ns={}, from v{} to v{})",
                        rec.metadata.name,
                        rec.metadata.namespace_id,
                        rec.metadata.key_version,
                        target_version
                    )
                })?;

            if dry_run {
                report.rotated += 1;
                continue;
            }

            let updated = storage
                .rotate_secret_ciphertext(RotateSecretCiphertext {
                    secret_id: rec.metadata.id,
                    expected_key_version: rec.metadata.key_version,
                    new_key_version: new_enc.key_version,
                    encrypted_dek: new_enc.encrypted_dek,
                    dek_nonce: new_enc.dek_nonce,
                    ciphertext: new_enc.ciphertext,
                    data_nonce: new_enc.data_nonce,
                })
                .await
                .with_context(|| {
                    format!("failed to persist rotated secret `{}`", rec.metadata.name)
                })?;

            if updated {
                report.rotated += 1;
                let _ = storage
                    .append_audit_log(NewAuditLog {
                        namespace_id: Some(rec.metadata.namespace_id),
                        actor: "cli:rotate-key".to_string(),
                        role: Role::Admin,
                        action: "secret.rotate_key".to_string(),
                        resource_type: "secret".to_string(),
                        resource_id: Some(rec.metadata.id.to_string()),
                        detail_json: serde_json::json!({
                            "name": rec.metadata.name,
                            "from_version": rec.metadata.key_version,
                            "to_version": target_version,
                        }),
                    })
                    .await;
            } else {
                report.skipped_concurrent += 1;
            }
        }
        if fetched < batch {
            break;
        }
    }

    Ok(report)
}

pub async fn run(args: RotateKeyArgs) -> Result<()> {
    let raw_key = normalize_optional_token(args.secret_master_key).context(
        "--secret-master-key (or SCHEDAR_SECRET_MASTER_KEY / server.auth.secret_master_key in config) is required",
    )?;
    let ring = MasterKeyRing::parse(&raw_key).context("invalid --secret-master-key ring")?;
    let target_version = args.target_version.unwrap_or_else(|| ring.active_version());
    let (storage, _ns) = connect_and_migrate(&args.database_url).await?;
    let report = rotate_secrets_in_storage(
        &*storage,
        &ring,
        target_version,
        args.batch_size,
        args.dry_run,
    )
    .await?;

    if report.dry_run {
        println!(
            "[dry-run] verified {} secret(s) for rotation to v{} (available versions: {:?})",
            report.scanned,
            report.target_version,
            ring.versions()
        );
    } else {
        println!(
            "Rotated {} / {} secret(s) to v{} (skipped concurrent updates: {})",
            report.rotated, report.scanned, report.target_version, report.skipped_concurrent
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use schedar_core::MasterKey;
    use schedar_storage::{NamespaceStore, SqliteStore, UpsertSecret};

    #[tokio::test]
    async fn rotate_secrets_in_storage_dry_run_and_live() {
        let store = SqliteStore::connect("sqlite::memory:").await.unwrap();
        store.migrate().await.unwrap();
        let ns = store.ensure_default_namespace().await.unwrap();

        let raw_v1 = hex::encode([0x1au8; 32]);
        let raw_v2 = hex::encode([0x2bu8; 32]);
        let ring = MasterKeyRing::parse(&format!("v1:{raw_v1},v2:{raw_v2}")).unwrap();

        for (name, val) in [("DB_PASS", "alpha"), ("API_KEY", "beta")] {
            let aad = secret_aad(ns.id, name);
            let enc = ring.encrypt_with_version(1, &aad, val.as_bytes()).unwrap();
            store
                .upsert_secret(UpsertSecret {
                    namespace_id: ns.id,
                    name: name.into(),
                    description: String::new(),
                    key_version: enc.key_version,
                    encrypted_dek: enc.encrypted_dek,
                    dek_nonce: enc.dek_nonce,
                    ciphertext: enc.ciphertext,
                    data_nonce: enc.data_nonce,
                })
                .await
                .unwrap();
        }

        // Dry run validates decryption without mutating DB.
        let dry = rotate_secrets_in_storage(&store, &ring, 2, 1, true)
            .await
            .unwrap();
        assert_eq!(dry.scanned, 2);
        assert_eq!(dry.rotated, 2);
        assert!(dry.dry_run);
        assert_eq!(
            store
                .list_secrets_for_rotation(2, None, 10)
                .await
                .unwrap()
                .len(),
            2
        );

        // Live rotation re-encrypts both secrets to v2 and records audit logs.
        let live = rotate_secrets_in_storage(&store, &ring, 2, 1, false)
            .await
            .unwrap();
        assert_eq!(live.scanned, 2);
        assert_eq!(live.rotated, 2);
        assert_eq!(live.skipped_concurrent, 0);
        assert!(store
            .list_secrets_for_rotation(2, None, 10)
            .await
            .unwrap()
            .is_empty());

        // Decryption works with ONLY v2 key now!
        let only_v2 = MasterKeyRing::from_single(2, MasterKey::parse(&raw_v2).unwrap()).unwrap();
        let recs = store
            .get_secrets_by_names(ns.id, &["DB_PASS".into(), "API_KEY".into()])
            .await
            .unwrap();
        assert_eq!(recs.len(), 2);
        for rec in recs {
            assert_eq!(rec.metadata.key_version, 2);
            let aad = secret_aad(rec.metadata.namespace_id, &rec.metadata.name);
            let plain = only_v2
                .decrypt(
                    &aad,
                    &EnvelopeCiphertext {
                        key_version: rec.metadata.key_version,
                        encrypted_dek: rec.encrypted_dek,
                        dek_nonce: rec.dek_nonce,
                        ciphertext: rec.ciphertext,
                        data_nonce: rec.data_nonce,
                    },
                )
                .unwrap();
            let expected = if rec.metadata.name == "DB_PASS" {
                b"alpha".as_slice()
            } else {
                b"beta".as_slice()
            };
            assert_eq!(plain.as_slice(), expected);
        }
    }
}
