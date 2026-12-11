//! `ActiveStorage::Previewer::VideoPreviewer`

use std::process::{Command, Stdio};

use nails::error::Result;

use super::{Previewer, draw};
use crate::analyzer::video::split_shell_words;
use crate::attached::{Attachable, AttachableInput};
use crate::config::config;
use crate::models::blob::Blob;

pub struct VideoPreviewer;

impl VideoPreviewer {
    pub fn ffmpeg_path() -> String {
        config().paths.get("ffmpeg").cloned().unwrap_or_else(|| "ffmpeg".into())
    }

    pub fn ffmpeg_exists() -> bool {
        Command::new(Self::ffmpeg_path()).arg("-version").stdout(Stdio::null()).stderr(Stdio::null()).status().is_ok_and(|s| s.success())
    }
}

impl Previewer for VideoPreviewer {
    fn accept(&self, blob: &Blob) -> bool {
        blob.is_video() && Self::ffmpeg_exists()
    }

    fn preview(&self, blob: &Blob, service_name: Option<&str>) -> Result<AttachableInput> {
        let cfg = config();
        let mut bytes = Vec::new();
        blob.open(None, |input| {
            let mut args = split_shell_words(&cfg.video_preview_input_arguments);
            args.extend(cfg.ffmpeg_format_whitelist_arguments());
            args.push("-i".into());
            args.push(input.display().to_string());
            args.extend(split_shell_words(&cfg.video_preview_arguments));
            args.push("-".into());
            bytes = draw(blob, &Self::ffmpeg_path(), &args)?;
            Ok(())
        })?;
        let mut attachable = Attachable::new(bytes, format!("{}.jpg", blob.filename().base())).content_type("image/jpeg");
        if let Some(svc) = service_name {
            attachable = attachable.service_name(svc);
        }
        Ok(AttachableInput::Attachable(attachable))
    }
}
