//! `nails console` saves bindings between lines and rebuilds them unchanged.
// The borrows pick the snapshot kind, as in the console's generated code.
#![allow(clippy::needless_borrow)]

use nails::console::{
    Binding, SnapshotNone as _, SnapshotOptionalRecord as _, SnapshotRecord as _, SnapshotRecords as _, SnapshotValue as _, restore_optional_record,
    restore_record, restore_records, restore_value,
};
use nails::prelude::*;

#[nails::model]
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Post {
    pub id: i64,
    pub title: String,
    pub price: Decimal,
    pub created_at: DateTime,
    pub updated_at: DateTime,
}

impl Validations for Post {}

fn json(snapshot: Option<String>, kind: &str) -> String {
    let snapshot = snapshot.unwrap();
    snapshot.strip_prefix(&format!("{kind}\t")).unwrap().to_string()
}

#[test]
fn bindings_round_trip() {
    let post = Post { id: 7, title: "unsaved edit".into(), price: Decimal::new(30, 2), created_at: nails::now(), ..Default::default() };
    let restored = restore_record(|| Ok(Post::default()), &json((&&&&&Binding(&post)).snapshot(), "record")).unwrap();
    assert_eq!(restored, post);

    let posts = vec![post.clone(), Post { id: 8, ..Default::default() }];
    assert_eq!(restore_records(|| Ok(vec![Post::default()]), &json((&&&&&Binding(&posts)).snapshot(), "records")).unwrap(), posts);

    for found in [Some(post.clone()), None] {
        assert_eq!(restore_optional_record(|| Ok(None::<Post>), &json((&&&&&Binding(&found)).snapshot(), "optional_record")).unwrap(), found);
    }

    let count: Option<i64> = Some(3);
    assert_eq!(restore_value(|| Ok(None::<i64>), &json((&&&&&Binding(&count)).snapshot(), "value")).unwrap(), Some(3));

    let iter = (1..3).map(|i| i * 2);
    assert_eq!((&&&&&Binding(&iter)).snapshot(), None);
}
