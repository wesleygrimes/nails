//! `ActiveStorage::Analyzer::AudioAnalyzer`: extracts `duration`, `bit_rate`,
//! `sample_rate`, and `tags` via `ffprobe`.

use std::collections::BTreeMap;

use nails::error::Result;
use serde_json::{Value as Json, json};

use super::Analyzer;
use super::video::{json_to_f64, json_to_i64, probe_video};
use crate::models::blob::Blob;

pub struct AudioAnalyzer;

impl Analyzer for AudioAnalyzer {
    fn accept(&self, blob: &Blob) -> bool {
        blob.is_audio()
    }

    fn metadata(&self, blob: &Blob) -> Result<BTreeMap<String, Json>> {
        let mut out = BTreeMap::new();
        let _ = blob.open(None, |path| {
            let probe = probe_video(path);
            out = extract_audio_metadata(&probe);
            Ok(())
        });
        Ok(out)
    }
}

pub fn extract_audio_metadata(probe: &Json) -> BTreeMap<String, Json> {
    let streams = probe.get("streams").and_then(Json::as_array).map_or(&[][..], Vec::as_slice);
    let audio_stream = streams.iter().find(|s| s.get("codec_type").and_then(Json::as_str) == Some("audio"));

    let mut map = BTreeMap::new();
    let Some(stream) = audio_stream else {
        return map;
    };
    if let Some(d) = stream.get("duration").and_then(json_to_f64) {
        map.insert("duration".into(), json!(d));
    }
    if let Some(br) = stream.get("bit_rate").and_then(json_to_i64) {
        map.insert("bit_rate".into(), json!(br));
    }
    if let Some(sr) = stream.get("sample_rate").and_then(json_to_i64) {
        map.insert("sample_rate".into(), json!(sr));
    }
    if let Some(tags) = stream.get("tags").and_then(Json::as_object) {
        map.insert("tags".into(), Json::Object(tags.clone()));
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActiveStorage::Analyzer::AudioAnalyzer#metadata
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Analyzer/AudioAnalyzer.html
    #[test]
    fn extracts_audio_metadata_from_ffprobe_json() {
        let probe = json!({
            "streams": [{
                "codec_type": "audio",
                "duration": "5.0",
                "bit_rate": "320340",
                "sample_rate": "44100",
                "tags": { "encoder": "Lavc57.64" }
            }]
        });
        let meta = extract_audio_metadata(&probe);
        assert_eq!(meta.get("duration"), Some(&json!(5.0)));
        assert_eq!(meta.get("bit_rate"), Some(&json!(320_340)));
        assert_eq!(meta.get("sample_rate"), Some(&json!(44_100)));
        assert_eq!(meta.get("tags"), Some(&json!({ "encoder": "Lavc57.64" })));
    }
}
