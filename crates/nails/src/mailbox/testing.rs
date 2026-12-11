//! `ActionMailbox::TestHelper` and `ActionMailbox::TestCase`.

use std::fmt;
use std::marker::PhantomData;
use std::path::PathBuf;

use crate::error::{Error, Result};
use crate::mailbox::base::{Mailbox, receive};
use crate::mailbox::conductor::InboundMailBuilder;
use crate::mailbox::inbound_email::{InboundEmail, InboundEmailStatus};

/// `create_inbound_email_from_source(source, status: :processing)`:
/// persists an [`InboundEmail`] with default `:processing` status (so `RoutingJob`
/// is NOT automatically enqueued, matching `ActionMailbox::TestHelper`).
pub fn create_inbound_email_from_source(source: impl AsRef<[u8]>) -> Result<InboundEmail> {
    create_inbound_email_from_source_with_status(source, InboundEmailStatus::Processing)
}

/// `create_inbound_email_from_source(source, status:)`.
pub fn create_inbound_email_from_source_with_status(source: impl AsRef<[u8]>, status: InboundEmailStatus) -> Result<InboundEmail> {
    InboundEmail::create_and_extract_message_id_with_status(source, status)?
        .ok_or_else(|| Error::Other("InboundEmail with identical message_id and checksum already exists".into()))
}

/// `create_inbound_email_from_fixture(fixture_name, status: :processing)`:
/// reads `test/fixtures/files/<fixture_name>` and creates an [`InboundEmail`].
pub fn create_inbound_email_from_fixture(fixture_name: &str) -> Result<InboundEmail> {
    create_inbound_email_from_fixture_with_status(fixture_name, InboundEmailStatus::Processing)
}

/// `create_inbound_email_from_fixture(fixture_name, status:)`.
pub fn create_inbound_email_from_fixture_with_status(fixture_name: &str, status: InboundEmailStatus) -> Result<InboundEmail> {
    let root = crate::app::current().map_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")), |a| a.root.clone());
    let bytes = std::fs::read(root.join("test/fixtures/files").join(fixture_name))?;
    create_inbound_email_from_source_with_status(bytes, status)
}

/// `create_inbound_email_from_mail(status: :processing, ...)` — builds an RFC 5322 email
/// (preserving `Bcc` in headers, matching Rails) and creates an [`InboundEmail`].
pub fn create_inbound_email_from_mail(builder: InboundMailBuilder) -> Result<InboundEmail> {
    create_inbound_email_from_mail_with_status(builder, InboundEmailStatus::Processing)
}

/// `create_inbound_email_from_mail(status:, ...)`.
pub fn create_inbound_email_from_mail_with_status(builder: InboundMailBuilder, status: InboundEmailStatus) -> Result<InboundEmail> {
    let raw = builder.to_rfc822()?;
    create_inbound_email_from_source_with_status(raw, status)
}

/// `receive_inbound_email_from_source(source)`: creates an [`InboundEmail`] and
/// routes it immediately through the configured mailbox router.
pub fn receive_inbound_email_from_source(source: impl AsRef<[u8]>) -> Result<InboundEmail> {
    let mut email = create_inbound_email_from_source(source)?;
    email.route()?;
    Ok(email)
}

/// `receive_inbound_email_from_fixture(fixture_name)`: loads a fixture and routes it immediately.
pub fn receive_inbound_email_from_fixture(fixture_name: &str) -> Result<InboundEmail> {
    let mut email = create_inbound_email_from_fixture(fixture_name)?;
    email.route()?;
    Ok(email)
}

/// `receive_inbound_email_from_mail(...)`: builds a mail and routes it immediately.
pub fn receive_inbound_email_from_mail(builder: InboundMailBuilder) -> Result<InboundEmail> {
    let mut email = create_inbound_email_from_mail(builder)?;
    email.route()?;
    Ok(email)
}

/// Unit test harness for a specific [`Mailbox`] (`ActionMailbox::TestCase`),
/// bypassing global router lookup to test one mailbox in isolation.
pub struct MailboxTest<M: Mailbox>(PhantomData<M>);

impl<M: Mailbox> fmt::Debug for MailboxTest<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("MailboxTest").field(&M::class_name()).finish()
    }
}

impl<M: Mailbox> MailboxTest<M> {
    /// Creates an [`InboundEmail`] from raw RFC 822 source and processes it with `M::receive`.
    pub fn process_source(source: impl AsRef<[u8]>) -> Result<InboundEmail> {
        let mut email = create_inbound_email_from_source(source)?;
        receive::<M>(&mut email)?;
        Ok(email)
    }

    /// Creates an [`InboundEmail`] from an [`InboundMailBuilder`] and processes it with `M::receive`.
    pub fn process_mail(builder: InboundMailBuilder) -> Result<InboundEmail> {
        let mut email = create_inbound_email_from_mail(builder)?;
        receive::<M>(&mut email)?;
        Ok(email)
    }

    /// Creates an [`InboundEmail`] from a fixture in `test/fixtures/files/` and processes it with `M::receive`.
    pub fn process_fixture(fixture_name: &str) -> Result<InboundEmail> {
        let mut email = create_inbound_email_from_fixture(fixture_name)?;
        receive::<M>(&mut email)?;
        Ok(email)
    }
}
