//! `ActionMailer::MailHelper`: plain-text email formatting helpers.

/// `ActionMailer::MailHelper#format_paragraph(text, len = 72, indent = 2)`.
///
/// Wraps `text` at `len` columns and indents each line by `indent` spaces.
pub fn format_paragraph(text: &str, len: usize, indent: usize) -> String {
    let mut lines: Vec<Vec<&str>> = vec![Vec::new()];

    for word in text.split_whitespace() {
        let first_present = !lines[0].is_empty();
        let last = lines.last().map_or(&[][..], Vec::as_slice);
        let candidate_len =
            if last.is_empty() { word.chars().count() } else { last.iter().map(|w| w.chars().count()).sum::<usize>() + last.len() + word.chars().count() };
        if first_present && candidate_len > len {
            lines.push(vec![word]);
        } else if let Some(line) = lines.last_mut() {
            line.push(word);
        }
    }

    let prefix = " ".repeat(indent);
    lines.into_iter().map(|words| format!("{prefix}{}", words.join(" "))).collect::<Vec<_>>().join("\n")
}

/// `ActionMailer::MailHelper#block_format(text)`.
///
/// Formats paragraphs separated by blank lines (indented 2 spaces, wrapped at
/// 72 columns) and puts `*` / `#` bullet points on their own lines.
pub fn block_format(text: &str) -> String {
    let mut paragraphs = Vec::new();
    let mut start = 0;
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\n' {
            let next = if i + 1 < bytes.len() && bytes[i + 1] == b'\r' { i + 2 } else { i + 1 };
            if next < bytes.len() && bytes[next] == b'\n' {
                paragraphs.push(&text[start..i]);
                start = next + 1;
                i = start;
                continue;
            }
        }
        i += 1;
    }
    paragraphs.push(&text[start..]);

    let formatted = paragraphs.into_iter().map(|p| format_paragraph(p, 72, 2)).collect::<Vec<_>>().join("\n\n");

    // Split on runs of `*` or `#`, keeping delimiters, matching Rails' `split(/(\*+|\#+)/)`.
    let mut tokens: Vec<&str> = Vec::new();
    let mut pos = 0;
    let fbytes = formatted.as_bytes();
    while pos < fbytes.len() {
        if fbytes[pos] == b'*' || fbytes[pos] == b'#' {
            let ch = fbytes[pos];
            let end = (pos..fbytes.len()).find(|&j| fbytes[j] != ch).unwrap_or(fbytes.len());
            tokens.push(&formatted[pos..end]);
            pos = end;
        } else {
            let end = (pos..fbytes.len()).find(|&j| fbytes[j] == b'*' || fbytes[j] == b'#').unwrap_or(fbytes.len());
            tokens.push(&formatted[pos..end]);
            pos = end;
        }
    }

    let mut output = String::with_capacity(formatted.len() + 16);
    let mut idx = 0;
    while idx < tokens.len() {
        let line = tokens[idx];
        idx += 1;
        if (line.starts_with('*') || line.starts_with('#')) && tokens.get(idx).is_some_and(|next| next.starts_with(' ')) {
            while output.ends_with(' ') {
                output.pop();
            }
            let item = tokens[idx].trim();
            idx += 1;
            output.push_str(&format!("  {line} {item}\n"));
        } else {
            output.push_str(line);
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    // Rails: ActionMailer::MailHelper#format_paragraph
    // https://api.rubyonrails.org/v8.1.0/classes/ActionMailer/MailHelper.html#method-i-format_paragraph
    #[test]
    fn format_paragraph_wraps_and_indents() {
        let text = "Here is a sample text with more than 40 characters";
        assert_eq!(format_paragraph(text, 25, 4), "    Here is a sample text\n    with more than 40\n    characters");
    }

    // Rails: ActionMailer::MailHelper#block_format
    // https://api.rubyonrails.org/v8.1.0/classes/ActionMailer/MailHelper.html#method-i-block_format
    #[test]
    fn block_format_handles_paragraphs_and_bullets() {
        let text = "  This is\n  the      paragraph.\n\n  * item1 * item2\n";
        assert_eq!(block_format(text), "  This is the paragraph.\n\n  * item1\n  * item2\n");
    }
}
