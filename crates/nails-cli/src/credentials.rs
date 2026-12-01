//! `nails credentials:edit` and `nails credentials:show`.

use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{BufRead, ErrorKind, IsTerminal, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;

use nails::credentials as creds;

fn environment(args: &[String]) -> Option<String> {
    args.iter().position(|a| a == "--environment" || a == "-e").and_then(|i| args.get(i + 1).cloned())
}

/// The credentials and key files, relative to the app root. Like Rails, no
/// `-e` means the global file, whatever `NAILS_ENV` is.
fn files(env: Option<&str>) -> (String, String) {
    match env {
        Some(env) => (format!("config/credentials/{env}.yml.enc"), format!("config/credentials/{env}.key")),
        None => ("config/credentials.yml.enc".to_string(), "config/master.key".to_string()),
    }
}

fn decrypt(root: &Path, file_rel: &str, key_rel: &str) -> Result<Option<String>, String> {
    let Ok(message) = std::fs::read_to_string(root.join(file_rel)) else {
        return Ok(None);
    };
    let key = creds::read_key(&root.join(key_rel))
        .ok_or_else(|| format!("Missing encryption key to decrypt {file_rel}. Set NAILS_MASTER_KEY or create {key_rel}."))?;
    let plain = creds::decrypt(&message, &key).map_err(|e| e.to_string())?;
    String::from_utf8(plain).map(Some).map_err(|_| "credentials are not UTF-8".to_string())
}

/// A fresh directory only the current user can enter, removed on drop unless kept.
struct PrivateDir(Option<PathBuf>);

impl PrivateDir {
    fn new(parent: &Path) -> std::io::Result<Self> {
        loop {
            let dir = parent.join(format!("nails-credentials-{}", creds::generate_key()));
            match DirBuilder::new().mode(0o700).create(&dir) {
                Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                result => return result.map(|()| Self(Some(dir))),
            }
        }
    }

    fn path(&self) -> &Path {
        self.0.as_deref().expect("kept")
    }

    fn keep(mut self) {
        self.0 = None;
    }
}

impl Drop for PrivateDir {
    fn drop(&mut self) {
        if let Some(dir) = &self.0 {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

fn create_private(path: &Path) -> std::io::Result<File> {
    OpenOptions::new().write(true).create_new(true).mode(0o600).open(path)
}

fn reopen() -> bool {
    if !std::io::stdin().is_terminal() {
        return false;
    }
    eprint!("Reopen the editor? [Y/n] ");
    let mut answer = String::new();
    std::io::stdin().lock().read_line(&mut answer).is_ok() && !answer.trim().to_lowercase().starts_with('n')
}

fn template() -> String {
    let secret: String = (0..4).map(|_| creds::generate_key()).collect();
    format!(
        "# aws:\n#   access_key_id: 123\n#   secret_access_key: 345\n\n# Used as the base secret for all MessageVerifiers in Nails, including the one protecting cookies.\nsecret_key_base: {secret}\n"
    )
}

fn write_key(root: &Path, rel: &str) -> Result<(), String> {
    let path = root.join(rel);
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    }
    std::fs::write(&path, creds::generate_key()).map_err(|e| e.to_string())?;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).map_err(|e| e.to_string())?;
    println!("      \x1b[1;32mcreate\x1b[0m  {rel}");
    Ok(())
}

/// Creates the key and an encrypted credentials file if they don't exist.
pub fn init(root: &Path, env: Option<&str>) -> Result<(), String> {
    let (file_rel, key_rel) = files(env);
    if root.join(&file_rel).exists() {
        return Ok(());
    }
    if !root.join(&key_rel).exists() && std::env::var("NAILS_MASTER_KEY").is_err() {
        write_key(root, &key_rel)?;
    }
    let key = creds::read_key(&root.join(&key_rel)).ok_or("missing key")?;
    std::fs::write(root.join(&file_rel), creds::encrypt(template().as_bytes(), &key).map_err(|e| e.to_string())? + "\n").map_err(|e| e.to_string())?;
    println!("      \x1b[1;32mcreate\x1b[0m  {file_rel}");
    for line in ["/config/master.key", "/config/credentials/*.key"] {
        let _ = crate::append_line(root, ".gitignore", line);
    }
    Ok(())
}

/// Opens the decrypted credentials in $VISUAL/$EDITOR and re-encrypts on save.
pub fn edit(root: &Path, args: &[String]) -> Result<(), String> {
    let env = environment(args);
    init(root, env.as_deref())?;
    let (file_rel, key_rel) = files(env.as_deref());
    let editor = std::env::var("VISUAL").or_else(|_| std::env::var("EDITOR")).map_err(|_| {
        "No $EDITOR to open file in. Assign one like this:\n\nEDITOR=\"code --wait\" nails credentials:edit\n\nFor editors that fork and exit immediately, it's important to pass a wait flag;\notherwise, the credentials will be saved immediately with no chance to edit.".to_string()
    })?;
    let plain = decrypt(root, &file_rel, &key_rel)?.unwrap_or_default();

    let dir = PrivateDir::new(&std::env::temp_dir()).map_err(|e| e.to_string())?;
    let tmp = dir.path().join("credentials.yml");
    create_private(&tmp).and_then(|mut f| f.write_all(plain.as_bytes())).map_err(|e| e.to_string())?;
    loop {
        // `sh -c` lets EDITOR carry flags, e.g. "code --wait".
        Command::new("sh").args(["-c", &format!("{editor} \"$1\""), "sh"]).arg(&tmp).status().map_err(|e| format!("could not run {editor}: {e}"))?;
        let edited = std::fs::read_to_string(&tmp).map_err(|e| e.to_string())?;
        if edited == plain {
            println!("File encrypted and saved. (No changes made.)");
            return Ok(());
        }
        match creds::Credentials::parse(&edited) {
            Ok(_) => {
                let key = creds::read_key(&root.join(&key_rel)).ok_or_else(|| format!("Missing encryption key {key_rel}"))?;
                let message = creds::encrypt(edited.as_bytes(), &key).map_err(|e| e.to_string())?;
                std::fs::write(root.join(&file_rel), message + "\n").map_err(|e| e.to_string())?;
                println!("File encrypted and saved: {file_rel}");
                return Ok(());
            }
            Err(e) => {
                eprintln!("{e}");
                if !reopen() {
                    dir.keep();
                    return Err(format!("{file_rel} was not changed. Your edits are in {}", tmp.display()));
                }
            }
        }
    }
}

/// Prints the decrypted credentials.
pub fn show(root: &Path, args: &[String]) -> Result<(), String> {
    let (file_rel, key_rel) = files(environment(args).as_deref());
    match decrypt(root, &file_rel, &key_rel)? {
        Some(yaml) => print!("{yaml}"),
        None => println!("No credentials found. Run `nails credentials:edit` to create them."),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edits_the_global_file_without_an_environment() {
        assert_eq!(files(None), ("config/credentials.yml.enc".into(), "config/master.key".into()));
        assert_eq!(files(Some("production")), ("config/credentials/production.yml.enc".into(), "config/credentials/production.key".into()));
    }

    #[test]
    fn creates_the_temp_file_privately() {
        let dir = PrivateDir::new(&std::env::temp_dir()).unwrap();
        assert_eq!(std::fs::metadata(dir.path()).unwrap().permissions().mode() & 0o077, 0);
        let path = dir.path().join("credentials.yml");
        create_private(&path).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        assert_eq!(create_private(&path).unwrap_err().kind(), ErrorKind::AlreadyExists);
        let kept = dir.path().to_path_buf();
        drop(dir);
        assert!(!kept.exists());
    }
}
