//! The `nails_rate_limits` store behind `Ctx::rate_limit`.

use std::time::Duration;

use nails::rate_limit::hit;

#[test]
fn rate_limit_store() {
    let db = std::env::temp_dir().join(format!("nails_rate_limits_{}.sqlite3", std::process::id()));
    let _ = std::fs::remove_file(&db);
    nails::record::establish_connection(&db);

    let minute = Duration::from_secs(60);
    assert_eq!((1..=4).map(|_| hit("sessions#create:1.2.3.4", minute).unwrap()).collect::<Vec<_>>(), [1, 2, 3, 4]);

    // other keys count separately
    assert_eq!(hit("sessions#create:5.6.7.8", minute).unwrap(), 1);
    assert_eq!(hit("sessions#create:1.2.3.4", minute).unwrap(), 5);

    // an expired window starts over
    assert_eq!(hit("short", minute).unwrap(), 1);
    assert_eq!(hit("short", minute).unwrap(), 2);
    nails::record::with_connection(|c| c.execute("UPDATE nails_rate_limits SET expires_at = '2000-01-01 00:00:00' WHERE key = 'short'", &[])).unwrap();
    assert_eq!(hit("short", minute).unwrap(), 1);
}
