//! `ActiveStorage::Analyzer::VideoAnalyzer`: extracts `width`, `height`,
//! `duration`, `angle`, `display_aspect_ratio`, `audio`, and `video` via `ffprobe`.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Command;

use nails::error::Result;
use serde_json::{Value as Json, json};

use super::Analyzer;
use crate::config::config;
use crate::models::blob::Blob;

pub struct VideoAnalyzer;

impl Analyzer for VideoAnalyzer {
    fn accept(&self, blob: &Blob) -> bool {
        blob.is_video()
    }

    fn metadata(&self, blob: &Blob) -> Result<BTreeMap<String, Json>> {
        let mut out = BTreeMap::new();
        let _ = blob.open(None, |path| {
            let probe = probe_video(path);
            out = extract_video_metadata(&probe);
            Ok(())
        });
        Ok(out)
    }
}

/// Parses ffprobe JSON into Active Storage video metadata (exact match to
/// `ActiveStorage::Analyzer::VideoAnalyzer#metadata`).
pub fn extract_video_metadata(probe: &Json) -> BTreeMap<String, Json> {
    let streams = probe.get("streams").and_then(Json::as_array).map_or(&[][..], Vec::as_slice);
    let container = probe.get("format").and_then(Json::as_object);
    let video_stream = streams.iter().find(|s| s.get("codec_type").and_then(Json::as_str) == Some("video"));
    let audio_stream = streams.iter().find(|s| s.get("codec_type").and_then(Json::as_str) == Some("audio"));

    let encoded_width = video_stream.and_then(|s| s.get("width")).and_then(json_to_f64);
    let encoded_height = video_stream.and_then(|s| s.get("height")).and_then(json_to_f64);

    let angle = video_stream.and_then(|s| s.get("tags").and_then(|t| t.get("rotate")).and_then(json_to_i64)).or_else(|| {
        video_stream
            .and_then(|s| s.get("side_data_list").and_then(Json::as_array))
            .and_then(|list| list.iter().find(|d| d.get("side_data_type").and_then(Json::as_str) == Some("Display Matrix")))
            .and_then(|dm| dm.get("rotation"))
            .and_then(json_to_i64)
    });

    let display_aspect_ratio = video_stream.and_then(|s| s.get("display_aspect_ratio").and_then(Json::as_str)).and_then(|desc| {
        let (n, d) = desc.split_once(':')?;
        let num: i64 = n.parse().ok()?;
        let den: i64 = d.parse().ok()?;
        (num != 0).then_some((num, den))
    });

    let computed_height = match (encoded_width, display_aspect_ratio) {
        (Some(ew), Some((num, den))) => Some(ew * (den as f64 / num as f64)),
        _ => None,
    };

    let rotated = matches!(angle, Some(90 | 270 | -90 | -270));
    let width = if rotated { computed_height.or(encoded_height) } else { encoded_width };
    let height = if rotated { encoded_width } else { computed_height.or(encoded_height) };

    let duration = video_stream.and_then(|s| s.get("duration")).or_else(|| container.and_then(|c| c.get("duration"))).and_then(json_to_f64);

    let mut map = BTreeMap::new();
    if let Some(w) = width {
        map.insert("width".into(), json!(w));
    }
    if let Some(h) = height {
        map.insert("height".into(), json!(h));
    }
    if let Some(d) = duration {
        map.insert("duration".into(), json!(d));
    }
    if let Some(a) = angle {
        map.insert("angle".into(), json!(a));
    }
    if let Some((num, den)) = display_aspect_ratio {
        map.insert("display_aspect_ratio".into(), json!([num, den]));
    }
    map.insert("audio".into(), json!(audio_stream.is_some()));
    map.insert("video".into(), json!(video_stream.is_some()));
    map
}

pub(crate) fn probe_video(path: &Path) -> Json {
    let cfg = config();
    let bin = cfg.paths.get("ffprobe").map_or("ffprobe", String::as_str);
    let mut args = vec!["-print_format".into(), "json".into(), "-show_streams".into(), "-show_format".into(), "-v".into(), "error".into()];
    args.extend(split_shell_words(&cfg.ffprobe_arguments));
    args.extend(cfg.ffmpeg_format_whitelist_arguments());
    args.push(path.display().to_string());

    let output = match Command::new(bin).args(&args).output() {
        Ok(o) => o,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            nails::log("Skipping video analysis because ffprobe isn't installed");
            return Json::Object(serde_json::Map::new());
        }
        Err(_) => return Json::Object(serde_json::Map::new()),
    };
    if !output.status.success() {
        nails::log(format!(
            "Video analysis failed because ffprobe exited with status {:?}. The file may be corrupt, or in a format outside config.active_storage.ffmpeg_allowed_formats.",
            output.status.code()
        ));
    }
    serde_json::from_slice(&output.stdout).unwrap_or_else(|_| Json::Object(serde_json::Map::new()))
}

pub(crate) fn split_shell_words(input: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    for ch in input.chars() {
        match (quote, ch) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), c) => cur.push(c),
            (None, '\'' | '"') => quote = Some(ch),
            (None, c) if c.is_whitespace() => {
                if !cur.is_empty() {
                    out.push(std::mem::take(&mut cur));
                }
            }
            (None, c) => cur.push(c),
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

pub(crate) fn json_to_f64(v: &Json) -> Option<f64> {
    v.as_f64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

pub(crate) fn json_to_i64(v: &Json) -> Option<i64> {
    v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveStorage::Analyzer::VideoAnalyzer metadata extraction & rotation swap
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Analyzer/VideoAnalyzer.html
    #[test]
    fn extracts_video_metadata_and_swaps_rotated_dimensions() {
        let probe = json!({
            "streams": [
                {
                    "codec_type": "video",
                    "width": 640,
                    "height": 480,
                    "duration": "5.166667",
                    "display_aspect_ratio": "4:3",
                    "side_data_list": [{ "side_data_type": "Display Matrix", "rotation": -90 }]
                },
                { "codec_type": "audio" }
            ]
        });
        let meta = extract_video_metadata(&probe);
        assert_eq!(meta.get("width"), Some(&json!(480.0)));
        assert_eq!(meta.get("height"), Some(&json!(640.0)));
        assert_eq!(meta.get("angle"), Some(&json!(-90)));
        assert_eq!(meta.get("display_aspect_ratio"), Some(&json!([4, 3])));
        assert_eq!(meta.get("audio"), Some(&json!(true)));
        assert_eq!(meta.get("video"), Some(&json!(true)));
    }
}
