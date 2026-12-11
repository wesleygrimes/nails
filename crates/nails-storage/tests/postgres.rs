#![cfg(feature = "postgres")]

use nails::db::Config as DbConfig;
use nails::prelude::*;
use nails_storage::prelude::*;
use nails_storage::{CreateBlobOptions, DiskService, ServiceRegistry, VariantRecord, schema, set_default_service};

fn pg_config() -> Option<DbConfig> {
    let url = std::env::var("NAILS_TEST_DATABASE_URL").ok()?;
    if url.is_empty() {
        return None;
    }
    Some(DbConfig::Postgres(url))
}

// Rails: ActiveStorage migrations & models on PostgreSQL
// https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Blob.html
#[test]
fn postgres_active_storage_schema_blobs_attachments_and_variants() {
    let Some(db) = pg_config() else {
        eprintln!("skipping postgres Active Storage test: NAILS_TEST_DATABASE_URL not set");
        return;
    };

    let dir = tempfile::tempdir().unwrap();
    let svc = std::sync::Arc::new(DiskService::new("pg_test", dir.path(), false));
    set_default_service(svc);
    let _ = ServiceRegistry::new(std::collections::BTreeMap::new());

    nails::record::establish(db);
    schema::ensure_tables().unwrap();
    // Clean previous test runs
    nails::record::with_connection(|c| {
        c.execute("DELETE FROM active_storage_variant_records", &[])?;
        c.execute("DELETE FROM active_storage_attachments", &[])?;
        c.execute("DELETE FROM active_storage_blobs", &[])?;
        Ok(())
    })
    .unwrap();

    let blob = Blob::create_and_upload(b"hello postgres", CreateBlobOptions::new("pg.txt")).unwrap();
    assert!(blob.is_persisted());
    assert_eq!(blob.download().unwrap(), b"hello postgres");

    // Unattached includes the blob
    assert!(Blob::unattached().load().unwrap().iter().any(|b| b.id == blob.id));

    // Create an attachment row; unattached no longer includes it
    let mut att = Attachment { name: "avatar".into(), record_type: "User".into(), record_id: 42, blob_id: blob.id, ..Attachment::default() };
    att.save().unwrap();
    assert!(!Blob::unattached().load().unwrap().iter().any(|b| b.id == blob.id));

    // Unique index on (record_type, record_id, name, blob_id) rejects duplicate
    let mut dup = Attachment { name: "avatar".into(), record_type: "User".into(), record_id: 42, blob_id: blob.id, ..Attachment::default() };
    assert!(dup.save().is_err());

    // VariantRecord uniqueness on (blob_id, variation_digest)
    let mut vr = VariantRecord { blob_id: blob.id, variation_digest: "digest-1".into(), ..VariantRecord::default() };
    vr.save().unwrap();
    let mut vr_dup = VariantRecord { blob_id: blob.id, variation_digest: "digest-1".into(), ..VariantRecord::default() };
    assert!(vr_dup.save().is_err());

    // Cleanup
    vr.destroy().unwrap();
    att.destroy().unwrap();
    blob.purge().unwrap();
}
