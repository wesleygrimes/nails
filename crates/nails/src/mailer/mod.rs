//! Action Mailer: outbound mail rendering, structured [`Mailer`] classes with
//! defaults, callbacks (`before_action`, `after_action`, `around_action`,
//! `before_deliver`, `after_deliver`, `around_deliver`), `rescue_from`,
//! parameterized mailers (`with(params)`), lazy [`MessageDelivery`],
//! [`MailerDeliveryJob`], pluggable [`DeliveryMethod`]s, interceptors,
//! observers, [`MailerPreviews`] (`/rails/mailers` & `/nails/mailers`), and
//! the development inbox (`/nails/mails`).
//!
//! Delivery depends on the environment:
//!
//! - development: written to `tmp/mails/` and browsable at `/nails/mails`
//! - test: kept in memory, see [`deliveries`]
//! - production: SMTP via `SMTP_URL` or [`SmtpSettings`]
//!
//! Override with `NAILS_MAIL_DELIVERY=file|test|smtp|sendmail` or [`set_delivery_method`].

pub mod base;
pub mod delivery;
pub mod helpers;
pub mod message;
pub mod previews;
pub mod rfc5322;
pub mod testing;

pub use base::{
    ALREADY_PROCESSED_MESSAGE, Mailer, MailerActionNext, MailerConfig, MailerCtx, MailerDefaults, MailerDeliverNext, MailerDeliveryJob, MessageDelivery,
    ParameterizedMailer, deliver_all_later, deliver_all_later_bang, register_mailer,
};
pub use delivery::{
    DeliveryMethod, FileSettings, MailInterceptor, MailObserver, SendmailSettings, SmtpAuthentication, SmtpSettings, add_delivery_method, clear_deliveries,
    clear_interceptors, clear_observers, default_options, deliveries, delivery_method, perform_deliveries, raise_delivery_errors, register_interceptor,
    register_interceptors, register_observer, register_observers, reset_config, set_default_options, set_delivery_method, set_file_settings,
    set_perform_deliveries, set_raise_delivery_errors, set_sendmail_settings, set_show_previews, set_smtp_settings, show_previews, unregister_interceptor,
    unregister_interceptors, unregister_observer, unregister_observers,
};
pub use helpers::{block_format, format_paragraph};
pub use message::{Attachment, Collector, CustomPart, DEFAULT_PARTS_ORDER, DeliveryOptions, InboundMailBuilder, Mail, MailDeliveryJob, MailError, Message};
pub use previews::{
    InlinePreviewInterceptor, MailerPreviews, PreviewInterceptor, preview, preview_with_params, register_preview_interceptor, reset_preview_interceptors,
    unregister_preview_interceptor,
};
pub use rfc5322::{MailAddress, MailPart, ParsedMail, decode_rfc2047, email_address_with_name, normalize_crlf};

pub(crate) use previews::{inbox, install_previews, previews_page};
