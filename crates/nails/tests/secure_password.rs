//! `#[nails(has_secure_password)]` against a real SQLite file.

use nails::migration::{self, Migration, Schema};
use nails::prelude::*;

#[nails::model]
#[derive(Debug, Clone, Default)]
#[nails(has_secure_password)]
pub struct User {
    pub id: i64,
    pub email_address: String,
    pub password_digest: String,
    #[nails(skip)]
    pub password: Option<String>,
    #[nails(skip)]
    pub password_confirmation: Option<String>,
}

impl Validations for User {}

fn create_users(m: &mut Schema) {
    m.create_table("users", |t| {
        t.string("email_address").not_null();
        t.string("password_digest").not_null();
    });
}

// Rails: ActiveModel::SecurePassword#has_secure_password and ActiveRecord::Base.authenticate_by
// https://api.rubyonrails.org/v8.1.0/classes/ActiveModel/SecurePassword/ClassMethods.html
#[test]
fn has_secure_password() {
    // SAFETY: set before anything else in this test binary reads the environment.
    unsafe { std::env::set_var("NAILS_ENV", "test") };
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("secure_password.sqlite3");
    nails::record::establish_connection(&db);
    migration::migrate(&[Migration::new("1", "CreateUsers", create_users)]).unwrap();

    let mut user = User::new(&Params::from_pairs(&[("email_address", "one@example.com"), ("password", "secret123")]));
    assert!(user.password_digest.starts_with("$2b$04$"), "hashed at the test cost: {}", user.password_digest);
    user.save().unwrap();

    let user = User::find(user.id).unwrap();
    assert_eq!(user.password, None, "the password itself is never stored");
    assert!(user.authenticate("secret123"));
    assert!(!user.authenticate("wrong"));
    assert!(!nails::__private::serde_json::to_string(&user).unwrap().contains("password"));

    assert_eq!(User::authenticate_by("email_address", "one@example.com", "secret123").unwrap().map(|u| u.id), Some(user.id));
    assert!(User::authenticate_by("email_address", "one@example.com", "wrong").unwrap().is_none());
    assert!(User::authenticate_by("email_address", "nobody@example.com", "secret123").unwrap().is_none());

    let mismatch = User::new(&Params::from_pairs(&[("password", "secret123"), ("password_confirmation", "secret124")]));
    assert_eq!(mismatch.errors().full_messages(), ["Password confirmation doesn't match Password"]);

    let mut blank = User::default();
    blank.set_password("");
    assert_eq!(blank.errors().full_messages(), ["Password can't be blank"]);

    let long = User::new(&Params::from_pairs(&[("password", &"a".repeat(73))]));
    assert_eq!(long.errors().full_messages(), ["Password is too long (maximum is 72 bytes)"]);
}
