//! Concurrent `db:migrate` runs against one SQLite file apply each migration once.

use nails::migration::{self, Migration, Schema};

fn create_posts(m: &mut Schema) {
    m.create_table("posts", |t| {
        t.string("title");
    });
    m.execute("INSERT INTO posts (title) VALUES ('once')", Some("DELETE FROM posts"));
}

fn create_comments(m: &mut Schema) {
    m.create_table("comments", |t| {
        t.text("body");
    });
}

#[test]
fn concurrent_migrations() {
    let db = std::env::temp_dir().join(format!("nails_migration_lock_{}.sqlite3", std::process::id()));
    let _ = std::fs::remove_file(&db);
    nails::record::establish_connection(&db);
    let migrations = [Migration::new("1", "CreatePosts", create_posts), Migration::new("2", "CreateComments", create_comments)];

    std::thread::scope(|s| {
        let runs: Vec<_> = (0..4).map(|_| s.spawn(|| migration::migrate(&migrations))).collect();
        for run in runs {
            run.join().unwrap().unwrap();
        }
    });
    assert_eq!(migration::applied_versions().unwrap(), ["1", "2"]);
    assert_eq!(nails::record::with_connection(|c| c.query_row::<i64>("SELECT COUNT(*) FROM posts", &[])).unwrap(), 1);
}
