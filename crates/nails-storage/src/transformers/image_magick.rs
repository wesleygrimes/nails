//! `ActiveStorage::Transformers::ImageMagick`: shells out to `magick`/`convert`
//! while enforcing Rails' `supported_image_processing_methods` allowlist and
//! `unsupported_image_processing_arguments` blocklist.

use std::path::Path;
use std::process::Command;

use nails::error::{Error, Result};
use nails::storage::StorageError;
use serde_json::Value as Json;
use tempfile::NamedTempFile;

use super::Transformer;
use crate::config::config;
use crate::models::variation::Transformations;

pub struct ImageMagickTransformer {
    transformations: Transformations,
}

impl ImageMagickTransformer {
    pub fn new(transformations: Transformations) -> Self {
        Self { transformations }
    }

    /// Validates all transformation method names and argument values against
    /// `config().supported_image_processing_methods` and
    /// `config().unsupported_image_processing_arguments` (matching Rails'
    /// `Transformers::ImageMagick#validate_transformation`).
    pub fn validate(&self) -> Result<()> {
        let cfg = config();
        for (name, arg) in self.transformations.iter() {
            let method_name = name.replace('-', "_");
            if !cfg.supported_image_processing_methods.iter().any(|m| m == &method_name) {
                return Err(Error::Storage(StorageError::UnsupportedImageProcessingMethod(format!(
                    "The provided transformation method is not supported: {method_name}."
                ))));
            }
            if method_name == "combine_options" {
                return Err(Error::Storage(StorageError::Error(
                    "Active Storage's ImageProcessing transformer doesn't support :combine_options, as it always generates a single command.".into(),
                )));
            }
            validate_arg_value(arg, &cfg.unsupported_image_processing_arguments)?;
        }
        Ok(())
    }

    /// Builds the `ImageMagick` CLI argument list for `input` -> `output`.
    pub fn build_args(&self, input: &Path, output: &Path) -> Result<Vec<String>> {
        self.validate()?;
        let mut args = vec![format!("{}[0]", input.display()), "-auto-orient".into()];
        for (name, arg) in self.transformations.iter() {
            if arg.is_null() || arg == &Json::Bool(false) {
                continue;
            }
            match name.as_str() {
                "resize_to_limit" => {
                    let (w, h) = dim_strings(arg);
                    args.extend(["-resize".into(), format!("{w}x{h}>")]);
                }
                "resize_to_fit" => {
                    let (w, h) = dim_strings(arg);
                    args.extend(["-resize".into(), format!("{w}x{h}")]);
                }
                "resize_to_fill" => {
                    let (w, h) = dim_strings(arg);
                    args.extend(["-resize".into(), format!("{w}x{h}^"), "-gravity".into(), "center".into(), "-extent".into(), format!("{w}x{h}")]);
                }
                "resize_and_pad" => {
                    let (w, h) = dim_strings(arg);
                    args.extend([
                        "-resize".into(),
                        format!("{w}x{h}"),
                        "-gravity".into(),
                        "center".into(),
                        "-background".into(),
                        "none".into(),
                        "-extent".into(),
                        format!("{w}x{h}"),
                    ]);
                }
                "crop" => {
                    if let Some(arr) = arg.as_array()
                        && arr.len() >= 4
                    {
                        args.extend(["-crop".into(), format!("{}x{}+{}+{}", arr[2], arr[3], arr[0], arr[1]), "+repage".into()]);
                    }
                }
                "colourspace" | "colorspace" => {
                    if let Some(s) = arg.as_str() {
                        args.extend(["-colorspace".into(), s.to_string()]);
                    }
                }
                "strip" => args.push("-strip".into()),
                "flip" => args.push("-flip".into()),
                "flop" => args.push("-flop".into()),
                "negate" => args.push("-negate".into()),
                other => {
                    let flag = format!("-{}", other.replace('_', "-"));
                    match arg {
                        Json::Bool(true) => args.push(flag),
                        Json::String(s) => args.extend([flag, s.clone()]),
                        Json::Number(n) => args.extend([flag, n.to_string()]),
                        Json::Array(items) => {
                            args.push(flag);
                            for item in items {
                                if let Some(s) = item.as_str() {
                                    args.push(s.to_string());
                                } else if !item.is_null() {
                                    args.push(item.to_string());
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        args.push(output.display().to_string());
        Ok(args)
    }
}

impl Transformer for ImageMagickTransformer {
    fn process(&self, input: &Path, format: &str) -> Result<NamedTempFile> {
        let out = tempfile::Builder::new().prefix("ActiveStorage-").suffix(&format!(".{}", format.to_ascii_lowercase())).tempfile()?;
        let args = self.build_args(input, out.path())?;
        let cfg = config();
        let bin = cfg.paths.get("magick").or_else(|| cfg.paths.get("convert")).map_or("magick", String::as_str);
        let status = Command::new(bin)
            .args(&args)
            .output()
            .or_else(|_| Command::new("convert").args(&args).output())
            .map_err(|e| Error::Storage(StorageError::Error(format!("running ImageMagick ({bin}): {e}"))))?;
        if !status.status.success() {
            let stderr = String::from_utf8_lossy(&status.stderr);
            return Err(Error::Storage(StorageError::Error(format!("ImageMagick failed ({}): {}", status.status, stderr.trim()))));
        }
        Ok(out)
    }
}

fn validate_arg_string(s: &str, blocked: &[String]) -> Result<()> {
    let lower = s.to_ascii_lowercase();
    if blocked.iter().any(|bad| lower.contains(bad.as_str())) {
        return Err(Error::Storage(StorageError::UnsupportedImageProcessingArgument(format!("Unsupported ImageMagick argument: {s}"))));
    }
    Ok(())
}

fn validate_arg_value(val: &Json, blocked: &[String]) -> Result<()> {
    match val {
        Json::String(s) => validate_arg_string(s, blocked),
        Json::Array(arr) => {
            for item in arr {
                validate_arg_value(item, blocked)?;
            }
            Ok(())
        }
        Json::Object(map) => {
            for (k, v) in map {
                validate_arg_string(k, blocked)?;
                validate_arg_value(v, blocked)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn dim_strings(val: &Json) -> (String, String) {
    let arr = val.as_array();
    let fmt = |idx: usize| arr.and_then(|a| a.get(idx)).filter(|v| !v.is_null()).map_or_default(|v| v.as_str().map_or_else(|| v.to_string(), str::to_string));
    (fmt(0), fmt(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Rails: ActiveStorage::Transformers::ImageMagick allowlist & argument denylist
    // https://api.rubyonrails.org/v8.1.0/classes/ActiveStorage/Transformers/ImageMagick.html
    #[test]
    fn rejects_unsupported_methods_combine_options_and_dangerous_arguments() {
        let mut bad_method = Transformations::new();
        bad_method.set("system", json!("whoami"));
        let err = ImageMagickTransformer::new(bad_method).validate().unwrap_err();
        assert!(matches!(err, Error::Storage(StorageError::UnsupportedImageProcessingMethod(_))));

        let mut combine = Transformations::new();
        combine.set("combine_options", json!({"resize": "100x100"}));
        assert!(ImageMagickTransformer::new(combine).validate().is_err());

        let mut bad_arg = Transformations::new();
        bad_arg.set("resize", json!("100x100 -write /tmp/pwned.png"));
        let err = ImageMagickTransformer::new(bad_arg).validate().unwrap_err();
        assert!(matches!(err, Error::Storage(StorageError::UnsupportedImageProcessingArgument(_))));

        let mut ok = Transformations::new();
        ok.set("resize_to_limit", json!([100, 100]));
        assert!(ImageMagickTransformer::new(ok).validate().is_ok());
    }
}
