use nails::prelude::*;
use nails_cache::{SolidCacheConfig, SolidCacheStore, schema};
use tempfile::TempDir;

#[test]
fn solid_cache_primary_db_invalidates_local_cache_on_rollback() {
    let dir = TempDir::new().unwrap();
    schema::reset_thread_cache();

    nails::record::establish_connection(dir.path().join("primary.sqlite3"));
    let solid = SolidCacheStore::new(SolidCacheConfig::new()).unwrap();
    solid.setup().unwrap();
    let store = solid.into_store();

    store.write("existing", &"original").unwrap();
    store.write("keep_deleted", &"still_here").unwrap();
    store.write("untouched", &"cached").unwrap();

    store.with_local_cache(|| {
        // Warm local cache before the transaction.
        assert_eq!(store.read::<String>("existing").unwrap().as_deref(), Some("original"));
        assert_eq!(store.read::<String>("untouched").unwrap().as_deref(), Some("cached"));

        // Roll back writes, write_multi, and delete+read inside a transaction.
        let rolled: nails::Result<()> = nails::transaction(|| {
            store.write("existing", &"rolled_back")?;
            store.write("brand_new", &"ghost")?;
            store.write_multi(&[("multi_a", "ghost_a"), ("multi_b", "ghost_b")])?;
            store.delete("keep_deleted")?;
            // Reading after delete records a LocalSlot::Miss inside the transaction.
            assert_eq!(store.read::<String>("keep_deleted")?, None);
            assert_eq!(store.read::<String>("existing")?.as_deref(), Some("rolled_back"));
            Err(Error::Other("abort".into()))
        });
        assert!(rolled.is_err());

        // For the rest of the request, local cache must reflect the rolled-back database state.
        assert_eq!(store.read::<String>("existing").unwrap().as_deref(), Some("original"));
        assert_eq!(store.read::<String>("brand_new").unwrap(), None);
        assert_eq!(store.read::<String>("multi_a").unwrap(), None);
        assert_eq!(store.read::<String>("multi_b").unwrap(), None);
        assert_eq!(store.read::<String>("keep_deleted").unwrap().as_deref(), Some("still_here"));
        assert_eq!(store.read::<String>("untouched").unwrap().as_deref(), Some("cached"));

        // Nested savepoint: an inner commit absorbed by an outer rollback must also invalidate.
        let outer_rolled: nails::Result<()> = nails::transaction(|| {
            nails::transaction(|| {
                store.write("existing", &"from_inner_commit")?;
                Ok(())
            })?;
            assert_eq!(store.read::<String>("existing")?.as_deref(), Some("from_inner_commit"));
            Err(Error::Other("outer abort".into()))
        });
        assert!(outer_rolled.is_err());
        assert_eq!(store.read::<String>("existing").unwrap().as_deref(), Some("original"));

        // Committed transaction keeps its written values in local cache and DB.
        nails::transaction(|| {
            store.write("existing", &"committed")?;
            Ok(())
        })
        .unwrap();
        assert_eq!(store.read::<String>("existing").unwrap().as_deref(), Some("committed"));
    });

    assert_eq!(store.read::<String>("existing").unwrap().as_deref(), Some("committed"));
    store.shutdown();
}
