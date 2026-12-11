//! `ActionMailbox::RoutingJob` and `ActionMailbox::IncinerationJob`.

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::jobs::{EnqueuedJob, Job, JobCtx, OnError};
use crate::mailbox::config_snapshot;
use crate::mailbox::inbound_email::InboundEmail;

/// `ActionMailbox::RoutingJob`: routes an [`InboundEmail`] asynchronously.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RoutingJob {
    pub inbound_email_id: i64,
}

impl Job for RoutingJob {
    fn queue(&self) -> &str {
        // Matches `queue_as { ActionMailbox.queues[:routing] }`.
        // `Job::queue` returns `&str`, so we cache the configured queue string.
        super::routing_queue_name()
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let mut email = InboundEmail::find(self.inbound_email_id)?;
        email.route()
    }
}

/// `ActionMailbox::IncinerationJob`: destroys a processed [`InboundEmail`] once
/// `ActionMailbox.incinerate_after` has elapsed. Discards itself if the record
/// was already deleted (`discard_on ActiveRecord::RecordNotFound`).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct IncinerationJob {
    pub inbound_email_id: i64,
}

impl IncinerationJob {
    /// `ActionMailbox::IncinerationJob.schedule(inbound_email)`.
    pub fn schedule(inbound_email: &InboundEmail) -> Result<EnqueuedJob> {
        Self::schedule_id(inbound_email.id)
    }

    pub(crate) fn schedule_id(inbound_email_id: i64) -> Result<EnqueuedJob> {
        let wait = config_snapshot().incinerate_after;
        Self { inbound_email_id }.set().wait(wait).perform_later()
    }
}

impl Job for IncinerationJob {
    fn queue(&self) -> &str {
        super::incineration_queue_name()
    }

    fn on_error(&self, _ctx: &JobCtx, err: &Error) -> OnError {
        if matches!(err, Error::RecordNotFound(_)) { OnError::Discard } else { OnError::Fail }
    }

    fn perform(&mut self, _ctx: &mut JobCtx) -> Result<()> {
        let mut email = InboundEmail::find(self.inbound_email_id)?;
        let _ = email.incinerate()?;
        Ok(())
    }
}
