//! Active Storage configuration (`lib/active_storage.rb`, `engine.rb`, and `config/storage.yml`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde_json::Value as Json;

use crate::analyzer::Analyzer;
use crate::previewer::Previewer;
use crate::transformers::TransformerFactory;

/// How blobs are automatically analyzed on attachment (`config.active_storage.analyze`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AnalyzeMode {
    /// Analyze asynchronously via `AnalyzeJob` (Rails default).
    #[default]
    Later,
    /// Analyze synchronously before validation (available to model validations).
    Immediately,
    /// Skip automatic analysis; analyze only when requested explicitly.
    Lazily,
}

/// Which controller route `url_for(blob)` / `rails_blob_path(blob)` resolves to.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RouteResolution {
    /// Redirect to a short-lived service URL (`:rails_storage_redirect`, Rails default).
    #[default]
    Redirect,
    /// Stream through the application (`:rails_storage_proxy`).
    Proxy,
}

/// Variant processor backend (`config.active_storage.variant_processor`).
#[derive(Clone)]
pub enum VariantProcessor {
    /// Pure-Rust `image` crate processor (Nails default — zero system dependencies).
    Image,
    /// `ImageMagick` CLI (`magick` / `convert`) with Rails method allowlist & argument denylist.
    ImageMagick,
    /// libvips CLI (`vips` / `vipsthumbnail`).
    Vips,
    /// Pass-through `NullTransformer` (`:disabled`).
    Disabled,
    /// Custom user-supplied [`TransformerFactory`].
    Custom(Arc<dyn TransformerFactory>),
}

impl std::fmt::Debug for VariantProcessor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Image => f.write_str("Image"),
            Self::ImageMagick => f.write_str("ImageMagick"),
            Self::Vips => f.write_str("Vips"),
            Self::Disabled => f.write_str("Disabled"),
            Self::Custom(_) => f.write_str("Custom(...)"),
        }
    }
}

impl PartialEq for VariantProcessor {
    fn eq(&self, other: &Self) -> bool {
        matches!(
            (self, other),
            (Self::Image, Self::Image) | (Self::ImageMagick, Self::ImageMagick) | (Self::Vips, Self::Vips) | (Self::Disabled, Self::Disabled)
        )
    }
}

/// Queue names for Active Storage background jobs (`config.active_storage.queues`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StorageQueues {
    pub analysis: Option<String>,
    pub purge: Option<String>,
    pub mirror: Option<String>,
    pub transform: Option<String>,
    pub preview_image: Option<String>,
    pub sync_metadata: Option<String>,
}

/// One named service entry parsed from `config/storage.yml`.
#[derive(Clone, Debug, PartialEq)]
pub struct ServiceEntry {
    pub service: String,
    pub options: BTreeMap<String, Json>,
}

/// Full Active Storage runtime configuration.
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone)]
pub struct StorageConfig {
    /// Selected default service name (`config.active_storage.service`, e.g. `"local"` or `"test"`).
    pub service: Option<String>,
    /// Named service definitions (`config/storage.yml`).
    pub service_configurations: BTreeMap<String, ServiceEntry>,
    pub variant_processor: VariantProcessor,
    pub analyzers: Vec<Arc<dyn Analyzer>>,
    pub previewers: Vec<Arc<dyn Previewer>>,
    pub analyze: AnalyzeMode,
    pub queues: StorageQueues,
    pub paths: BTreeMap<String, String>,
    pub variable_content_types: Vec<String>,
    pub web_image_content_types: Vec<String>,
    pub binary_content_type: String,
    pub content_types_to_serve_as_binary: Vec<String>,
    pub content_types_allowed_inline: Vec<String>,
    pub supported_image_processing_methods: Vec<String>,
    pub unsupported_image_processing_arguments: Vec<String>,
    pub streaming_chunk_max_size: usize,
    pub streaming_max_ranges: usize,
    pub service_urls_expire_in: Duration,
    pub urls_expire_in: Option<Duration>,
    pub touch_attachment_records: bool,
    pub routes_prefix: String,
    pub draw_routes: bool,
    pub draw_direct_upload_route: bool,
    pub resolve_model_to_route: RouteResolution,
    pub track_variants: bool,
    pub s3_public_uploads_via_acl: bool,
    pub video_preview_arguments: String,
    pub video_preview_input_arguments: String,
    pub ffprobe_arguments: String,
    pub ffmpeg_allowed_formats: Option<Vec<String>>,
    pub multiple_file_field_include_hidden: bool,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            service: None,
            service_configurations: BTreeMap::new(),
            variant_processor: VariantProcessor::Image,
            analyzers: crate::analyzer::default_analyzers(),
            previewers: crate::previewer::default_previewers(),
            analyze: AnalyzeMode::Later,
            queues: StorageQueues::default(),
            paths: BTreeMap::new(),
            variable_content_types: default_variable_content_types(),
            web_image_content_types: default_web_image_content_types(),
            binary_content_type: "application/octet-stream".into(),
            content_types_to_serve_as_binary: default_content_types_to_serve_as_binary(),
            content_types_allowed_inline: default_content_types_allowed_inline(),
            supported_image_processing_methods: default_supported_image_processing_methods(),
            unsupported_image_processing_arguments: default_unsupported_image_processing_arguments(),
            streaming_chunk_max_size: 100 * 1024 * 1024,
            streaming_max_ranges: 1,
            service_urls_expire_in: Duration::from_mins(5),
            urls_expire_in: None,
            touch_attachment_records: true,
            routes_prefix: "/rails/active_storage".into(),
            draw_routes: true,
            draw_direct_upload_route: true,
            resolve_model_to_route: RouteResolution::Redirect,
            track_variants: true,
            s3_public_uploads_via_acl: true,
            video_preview_arguments: "-y -vframes 1 -f image2".into(),
            video_preview_input_arguments: String::new(),
            ffprobe_arguments: String::new(),
            ffmpeg_allowed_formats: Some(default_ffmpeg_allowed_formats()),
            multiple_file_field_include_hidden: true,
        }
    }
}

impl StorageConfig {
    pub fn service(mut self, name: impl Into<String>) -> Self {
        self.service = Some(name.into());
        self
    }

    pub fn variant_processor(mut self, processor: VariantProcessor) -> Self {
        self.variant_processor = processor;
        self
    }

    pub fn track_variants(mut self, track: bool) -> Self {
        self.track_variants = track;
        self
    }

    pub fn analyze(mut self, mode: AnalyzeMode) -> Self {
        self.analyze = mode;
        self
    }

    pub fn routes_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.routes_prefix = prefix.into();
        self
    }

    pub fn draw_routes(mut self, draw: bool) -> Self {
        self.draw_routes = draw;
        self
    }

    pub fn draw_direct_upload_route(mut self, draw: bool) -> Self {
        self.draw_direct_upload_route = draw;
        self
    }

    pub fn resolve_model_to_route(mut self, resolution: RouteResolution) -> Self {
        self.resolve_model_to_route = resolution;
        self
    }

    pub fn service_urls_expire_in(mut self, duration: Duration) -> Self {
        self.service_urls_expire_in = duration;
        self
    }

    pub fn urls_expire_in(mut self, duration: Option<Duration>) -> Self {
        self.urls_expire_in = duration;
        self
    }

    pub fn add_service(mut self, name: impl Into<String>, service: impl Into<String>, options: BTreeMap<String, Json>) -> Self {
        self.service_configurations.insert(name.into(), ServiceEntry { service: service.into(), options });
        self
    }

    pub fn add_disk_service(self, name: impl Into<String>, root: impl AsRef<Path>, public: bool) -> Self {
        let mut opts = BTreeMap::new();
        opts.insert("root".into(), Json::String(root.as_ref().to_string_lossy().into_owned()));
        opts.insert("public".into(), Json::Bool(public));
        self.add_service(name, "Disk", opts)
    }

    /// Returns `["-format_whitelist", "mov,matroska,..."]` when `ffmpeg_allowed_formats` is `Some`.
    pub fn ffmpeg_format_whitelist_arguments(&self) -> Vec<String> {
        match &self.ffmpeg_allowed_formats {
            Some(list) => vec!["-format_whitelist".into(), list.join(",")],
            None => vec![],
        }
    }

    /// Loads `config/storage/{env}.yml` (or `config/storage.yml`) relative to `root`.
    pub fn load_yaml_file(root: &Path, env: &str) -> Result<Option<BTreeMap<String, ServiceEntry>>> {
        let env_path = root.join(format!("config/storage/{env}.yml"));
        let path = if env_path.exists() { env_path } else { root.join("config/storage.yml") };
        if !path.exists() {
            return Ok(None);
        }
        let raw = std::fs::read_to_string(&path).map_err(|e| Error::Storage(StorageError::Configuration(format!("{}: {e}", path.display()))))?;
        let parsed = parse_storage_yaml(&raw, root)?;
        Ok(Some(parsed))
    }
}

/// Parses `config/storage.yml` YAML text, resolving `${VAR}`, `${VAR:-default}`,
/// and relative paths against `root`.
pub fn parse_storage_yaml(raw: &str, root: &Path) -> Result<BTreeMap<String, ServiceEntry>> {
    let expanded = expand_env_vars(raw);
    let doc: serde_yaml::Value =
        serde_yaml::from_str(&expanded).map_err(|e| Error::Storage(StorageError::Configuration(format!("parsing config/storage.yml: {e}"))))?;
    let Some(mapping) = doc.as_mapping() else {
        return Ok(BTreeMap::new());
    };
    let mut entries = BTreeMap::new();
    for (k, v) in mapping {
        let Some(name) = k.as_str() else { continue };
        let Some(sub) = v.as_mapping() else { continue };
        let json_val = serde_json::to_value(v).map_err(|e| Error::Storage(StorageError::Configuration(format!("converting storage config '{name}': {e}"))))?;
        let Some(obj) = json_val.as_object() else { continue };
        let Some(service) = obj.get("service").and_then(Json::as_str).map(str::to_string) else {
            return Err(Error::Storage(StorageError::Configuration(format!("service entry '{name}' is missing required `service` key"))));
        };
        let mut options = BTreeMap::new();
        for (ok, ov) in obj {
            if ok == "service" {
                continue;
            }
            if ok == "root"
                && let Some(p) = ov.as_str()
            {
                let resolved = resolve_root_path(root, p);
                options.insert(ok.clone(), Json::String(resolved.to_string_lossy().into_owned()));
            } else {
                options.insert(ok.clone(), ov.clone());
            }
        }
        let _ = sub;
        entries.insert(name.to_string(), ServiceEntry { service, options });
    }
    Ok(entries)
}

fn resolve_root_path(app_root: &Path, raw: &str) -> PathBuf {
    let p = Path::new(raw);
    if p.is_absolute() { p.to_path_buf() } else { app_root.join(p) }
}

fn expand_env_vars(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        if let Some(end) = after.find('}') {
            let expr = &after[..end];
            let (var, default) = match expr.split_once(":-") {
                Some((v, d)) => (v.trim(), Some(d)),
                None => (expr.trim(), None),
            };
            if let Ok(val) = std::env::var(var)
                && !val.is_empty()
            {
                out.push_str(&val);
            } else if let Some(d) = default {
                out.push_str(d);
            }
            rest = &after[end + 1..];
        } else {
            out.push_str("${");
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

/// Global Active Storage configuration store.
static CONFIG: RwLock<Option<StorageConfig>> = RwLock::new(None);

/// Returns a clone of the active [`StorageConfig`].
pub fn config() -> StorageConfig {
    let guard = CONFIG.read().unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.clone().unwrap_or_default()
}

/// Replaces the global [`StorageConfig`].
pub fn set_config(cfg: StorageConfig) {
    *CONFIG.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(cfg);
}

/// Mutates the global [`StorageConfig`] in place.
pub fn configure(f: impl FnOnce(&mut StorageConfig)) {
    let mut guard = CONFIG.write().unwrap_or_else(std::sync::PoisonError::into_inner);
    let cfg = guard.get_or_insert_with(StorageConfig::default);
    f(cfg);
}

pub fn default_variable_content_types() -> Vec<String> {
    [
        "image/png",
        "image/gif",
        "image/jpeg",
        "image/tiff",
        "image/bmp",
        "image/vnd.adobe.photoshop",
        "image/vnd.microsoft.icon",
        "image/webp",
        "image/avif",
        "image/heic",
        "image/heif",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

pub fn default_web_image_content_types() -> Vec<String> {
    ["image/png", "image/jpeg", "image/gif"].into_iter().map(str::to_string).collect()
}

pub fn default_content_types_to_serve_as_binary() -> Vec<String> {
    [
        "text/html",
        "image/svg+xml",
        "application/postscript",
        "application/x-shockwave-flash",
        "text/xml",
        "application/xml",
        "application/xhtml+xml",
        "application/mathml+xml",
        "text/cache-manifest",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

pub fn default_content_types_allowed_inline() -> Vec<String> {
    [
        "image/webp",
        "image/avif",
        "image/png",
        "image/gif",
        "image/jpeg",
        "image/tiff",
        "image/bmp",
        "image/vnd.adobe.photoshop",
        "image/vnd.microsoft.icon",
        "application/pdf",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}

pub fn default_unsupported_image_processing_arguments() -> Vec<String> {
    ["-debug", "-display", "-distribute-cache", "-help", "-path", "-print", "-set", "-verbose", "-version", "-write", "-write-mask"]
        .into_iter()
        .map(str::to_string)
        .collect()
}

pub fn default_ffmpeg_allowed_formats() -> Vec<String> {
    ["mov", "matroska", "avi", "mpeg", "mpegts", "flv", "asf", "ogg", "mp3", "wav", "flac", "aac", "aiff", "caf"].into_iter().map(str::to_string).collect()
}

pub fn default_supported_image_processing_methods() -> Vec<String> {
    [
        "adaptive_blur",
        "adaptive_resize",
        "adaptive_sharpen",
        "adjoin",
        "affine",
        "alpha",
        "annotate",
        "antialias",
        "append",
        "attenuate",
        "authenticate",
        "auto_gamma",
        "auto_level",
        "auto_orient",
        "auto_threshold",
        "backdrop",
        "background",
        "bench",
        "bias",
        "bilateral_blur",
        "black_point_compensation",
        "black_threshold",
        "blend",
        "blue_primary",
        "blue_shift",
        "blur",
        "border",
        "bordercolor",
        "borderwidth",
        "brightness_contrast",
        "cache",
        "canny",
        "caption",
        "channel",
        "channel_fx",
        "charcoal",
        "chop",
        "clahe",
        "clamp",
        "clip",
        "clip_path",
        "clone",
        "clut",
        "coalesce",
        "colorize",
        "colormap",
        "color_matrix",
        "colors",
        "colorspace",
        "colourspace",
        "color_threshold",
        "combine",
        "combine_options",
        "comment",
        "compare",
        "complex",
        "compose",
        "composite",
        "compress",
        "connected_components",
        "contrast",
        "contrast_stretch",
        "convert",
        "convolve",
        "copy",
        "crop",
        "cycle",
        "deconstruct",
        "define",
        "delay",
        "delete",
        "density",
        "depth",
        "descend",
        "deskew",
        "despeckle",
        "direction",
        "displace",
        "dispose",
        "dissimilarity_threshold",
        "dissolve",
        "distort",
        "dither",
        "draw",
        "duplicate",
        "edge",
        "emboss",
        "encoding",
        "endian",
        "enhance",
        "equalize",
        "evaluate",
        "evaluate_sequence",
        "extent",
        "extract",
        "family",
        "features",
        "fft",
        "fill",
        "filter",
        "flatten",
        "flip",
        "floodfill",
        "flop",
        "font",
        "foreground",
        "format",
        "frame",
        "function",
        "fuzz",
        "fx",
        "gamma",
        "gaussian_blur",
        "geometry",
        "gravity",
        "grayscale",
        "green_primary",
        "hald_clut",
        "highlight_color",
        "hough_lines",
        "iconGeometry",
        "iconic",
        "identify",
        "ift",
        "illuminant",
        "immutable",
        "implode",
        "insert",
        "intensity",
        "intent",
        "interlace",
        "interline_spacing",
        "interpolate",
        "interpolative_resize",
        "interword_spacing",
        "kerning",
        "kmeans",
        "kuwahara",
        "label",
        "lat",
        "layers",
        "level",
        "level_colors",
        "limit",
        "limits",
        "linear_stretch",
        "linewidth",
        "liquid_rescale",
        "list",
        "log",
        "loop",
        "lowlight_color",
        "magnify",
        "map",
        "mattecolor",
        "median",
        "mean_shift",
        "metric",
        "mode",
        "modulate",
        "moments",
        "monitor",
        "monochrome",
        "morph",
        "morphology",
        "mosaic",
        "motion_blur",
        "name",
        "negate",
        "noise",
        "normalize",
        "opaque",
        "ordered_dither",
        "orient",
        "page",
        "paint",
        "pause",
        "perceptible",
        "ping",
        "pointsize",
        "polaroid",
        "poly",
        "posterize",
        "precision",
        "preview",
        "process",
        "quality",
        "quantize",
        "quiet",
        "radial_blur",
        "raise",
        "random_threshold",
        "range_threshold",
        "red_primary",
        "regard_warnings",
        "region",
        "remote",
        "render",
        "repage",
        "resample",
        "resize",
        "resize_to_fill",
        "resize_to_fit",
        "resize_to_limit",
        "resize_and_pad",
        "respect_parentheses",
        "reverse",
        "roll",
        "rotate",
        "sample",
        "sampling_factor",
        "scale",
        "scene",
        "screen",
        "seed",
        "segment",
        "selective_blur",
        "separate",
        "sepia_tone",
        "shade",
        "shadow",
        "shared_memory",
        "sharpen",
        "shave",
        "shear",
        "sigmoidal_contrast",
        "silent",
        "similarity_threshold",
        "size",
        "sketch",
        "smush",
        "snaps",
        "solarize",
        "sort_pixels",
        "sparse_color",
        "splice",
        "spread",
        "statistic",
        "stegano",
        "stereo",
        "storage_type",
        "stretch",
        "strip",
        "stroke",
        "strokewidth",
        "style",
        "subimage_search",
        "swap",
        "swirl",
        "synchronize",
        "taint",
        "text_font",
        "threshold",
        "thumbnail",
        "tile_offset",
        "tint",
        "title",
        "transform",
        "transparent",
        "transparent_color",
        "transpose",
        "transverse",
        "treedepth",
        "trim",
        "type",
        "undercolor",
        "unique_colors",
        "units",
        "unsharp",
        "update",
        "valid_image",
        "view",
        "vignette",
        "virtual_pixel",
        "visual",
        "watermark",
        "wave",
        "wavelet_denoise",
        "weight",
        "white_balance",
        "white_point",
        "white_threshold",
        "window",
        "window_group",
    ]
    .into_iter()
    .map(str::to_string)
    .collect()
}
