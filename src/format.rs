use grammers_client::parsers::{parse_html_message, parse_markdown_message};
use grammers_tl_types as tl;
use serde_json::Value;

pub const MAX_MESSAGE_UTF16_LEN: usize = 4096;

/// Replace case-insensitive `<br>`, `<br/>`, `<br />` tags with `\n` (matching `transport.py`).
pub fn replace_html_br(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'<' && i + 3 < bytes.len() {
            let b1 = bytes[i + 1].to_ascii_lowercase();
            let b2 = bytes[i + 2].to_ascii_lowercase();
            if b1 == b'b' && b2 == b'r' {
                let mut j = i + 3;
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                if j < bytes.len() && bytes[j] == b'/' {
                    j += 1;
                }
                if j < bytes.len() && bytes[j] == b'>' {
                    out.push('\n');
                    i = j + 1;
                    continue;
                }
            }
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Format text or caption according to `parse_mode` (HTML / Markdown / MarkdownV2)
/// or optional explicit Bot API `entities` JSON array.
pub fn format_message(
    raw_text: &str,
    parse_mode: Option<&str>,
    explicit_entities: Option<&Value>,
    require_non_empty: bool,
) -> Result<(String, Vec<tl::enums::MessageEntity>), String> {
    if require_non_empty && raw_text.trim().is_empty() {
        return Err("text is required".to_string());
    }
    let mode = parse_mode.unwrap_or("").trim().to_ascii_lowercase();
    match mode.as_str() {
        "html" => {
            let prepared = replace_html_br(raw_text);
            let (text, entities) = parse_html_message(&prepared);
            Ok((text, entities))
        }
        "markdown" | "markdownv2" => {
            let (text, entities) = parse_markdown_message(raw_text);
            Ok((text, entities))
        }
        _ => {
            let entities = explicit_entities
                .and_then(parse_bot_api_entities)
                .unwrap_or_default();
            Ok((raw_text.to_string(), entities))
        }
    }
}

/// Convert Bot API `MessageEntity` JSON objects into TL `MessageEntity` values.
fn parse_bot_api_entities(val: &Value) -> Option<Vec<tl::enums::MessageEntity>> {
    let arr = val.as_array()?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let kind = item.get("type")?.as_str()?;
        let offset = item.get("offset")?.as_i64()? as i32;
        let length = item.get("length")?.as_i64()? as i32;
        if offset < 0 || length <= 0 {
            continue;
        }
        let ent = match kind {
            "bold" => tl::enums::MessageEntity::Bold(tl::types::MessageEntityBold {
                offset,
                length,
            }),
            "italic" => tl::enums::MessageEntity::Italic(tl::types::MessageEntityItalic {
                offset,
                length,
            }),
            "underline" => {
                tl::enums::MessageEntity::Underline(tl::types::MessageEntityUnderline {
                    offset,
                    length,
                })
            }
            "strikethrough" => {
                tl::enums::MessageEntity::Strike(tl::types::MessageEntityStrike { offset, length })
            }
            "spoiler" => tl::enums::MessageEntity::Spoiler(tl::types::MessageEntitySpoiler {
                offset,
                length,
            }),
            "code" => tl::enums::MessageEntity::Code(tl::types::MessageEntityCode {
                offset,
                length,
            }),
            "pre" => tl::enums::MessageEntity::Pre(tl::types::MessageEntityPre {
                offset,
                length,
                language: item
                    .get("language")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            }),
            "text_link" => {
                let url = item.get("url").and_then(Value::as_str).unwrap_or("");
                tl::enums::MessageEntity::TextUrl(tl::types::MessageEntityTextUrl {
                    offset,
                    length,
                    url: url.to_string(),
                })
            }
            "blockquote" | "expandable_blockquote" => {
                tl::enums::MessageEntity::Blockquote(tl::types::MessageEntityBlockquote {
                    collapsed: kind == "expandable_blockquote",
                    offset,
                    length,
                })
            }
            _ => continue,
        };
        out.push(ent);
    }
    Some(out)
}

/// Split `text` and its UTF-16 `entities` into chunks of at most `max_utf16` UTF-16 code units.
/// Never splits inside a UTF-16 surrogate pair (since splitting occurs on Rust `char` boundaries).
/// Prefers breaking at `\n`, then whitespace, then hard `char` boundary.
pub fn split_text_with_entities(
    text: &str,
    entities: &[tl::enums::MessageEntity],
    max_utf16: usize,
) -> Vec<(String, Vec<tl::enums::MessageEntity>)> {
    let max_utf16 = max_utf16.max(2);
    if text.is_empty() {
        return Vec::new();
    }

    // Build table of (byte_idx, utf16_idx) for every char boundary.
    let mut chunks = Vec::new();
    let mut start_byte = 0usize;
    let mut start_u16 = 0usize;

    while start_byte < text.len() {
        let rest = &text[start_byte..];
        let mut cur_u16 = 0usize;
        let mut end_byte = start_byte;
        let mut last_newline: Option<(usize, usize)> = None; // (byte_end_excl_nl, u16_len)
        let mut last_space: Option<(usize, usize)> = None;
        let mut hit_limit = false;

        for (rel_byte, ch) in rest.char_indices() {
            let ch_u16 = ch.len_utf16();
            if cur_u16 + ch_u16 > max_utf16 {
                hit_limit = true;
                break;
            }
            let abs_after = start_byte + rel_byte + ch.len_utf8();
            cur_u16 += ch_u16;
            end_byte = abs_after;
            if ch == '\n' {
                last_newline = Some((abs_after, cur_u16));
            } else if ch.is_whitespace() {
                last_space = Some((abs_after, cur_u16));
            }
        }

        let (chosen_end_byte, chosen_u16_len) = if !hit_limit {
            (text.len(), cur_u16)
        } else if let Some((b, u)) = last_newline {
            if b > start_byte {
                (b, u)
            } else {
                (end_byte, cur_u16)
            }
        } else if let Some((b, u)) = last_space {
            if b > start_byte {
                (b, u)
            } else {
                (end_byte, cur_u16)
            }
        } else {
            (end_byte, cur_u16)
        };

        // Guard against zero-progress in degenerate case.
        let (chosen_end_byte, chosen_u16_len) = if chosen_end_byte == start_byte {
            let ch = rest.chars().next().unwrap();
            (start_byte + ch.len_utf8(), ch.len_utf16())
        } else {
            (chosen_end_byte, chosen_u16_len)
        };

        let chunk_str = &text[start_byte..chosen_end_byte];
        let chunk_end_u16 = start_u16 + chosen_u16_len;
        let chunk_entities = slice_entities(entities, start_u16 as i32, chunk_end_u16 as i32);
        chunks.push((chunk_str.to_string(), chunk_entities));

        start_byte = chosen_end_byte;
        start_u16 = chunk_end_u16;
    }

    chunks
}

fn slice_entities(
    entities: &[tl::enums::MessageEntity],
    chunk_start: i32,
    chunk_end: i32,
) -> Vec<tl::enums::MessageEntity> {
    let mut out = Vec::new();
    for ent in entities {
        let (orig_off, orig_len) = entity_span(ent);
        let orig_end = orig_off.saturating_add(orig_len);
        let s = orig_off.max(chunk_start);
        let e = orig_end.min(chunk_end);
        if e <= s {
            continue;
        }
        let mut cloned = ent.clone();
        set_entity_span(&mut cloned, s - chunk_start, e - s);
        out.push(cloned);
    }
    out
}

fn entity_span(ent: &tl::enums::MessageEntity) -> (i32, i32) {
    use tl::enums::MessageEntity as E;
    match ent {
        E::Unknown(e) => (e.offset, e.length),
        E::Mention(e) => (e.offset, e.length),
        E::Hashtag(e) => (e.offset, e.length),
        E::BotCommand(e) => (e.offset, e.length),
        E::Url(e) => (e.offset, e.length),
        E::Email(e) => (e.offset, e.length),
        E::Bold(e) => (e.offset, e.length),
        E::Italic(e) => (e.offset, e.length),
        E::Code(e) => (e.offset, e.length),
        E::Pre(e) => (e.offset, e.length),
        E::TextUrl(e) => (e.offset, e.length),
        E::MentionName(e) => (e.offset, e.length),
        E::InputMessageEntityMentionName(e) => (e.offset, e.length),
        E::Phone(e) => (e.offset, e.length),
        E::Cashtag(e) => (e.offset, e.length),
        E::Underline(e) => (e.offset, e.length),
        E::Strike(e) => (e.offset, e.length),
        E::BankCard(e) => (e.offset, e.length),
        E::Spoiler(e) => (e.offset, e.length),
        E::CustomEmoji(e) => (e.offset, e.length),
        E::Blockquote(e) => (e.offset, e.length),
        E::FormattedDate(e) => (e.offset, e.length),
        E::DiffInsert(e) => (e.offset, e.length),
        E::DiffReplace(e) => (e.offset, e.length),
        E::DiffDelete(e) => (e.offset, e.length),
        E::TonAddress(e) => (e.offset, e.length),
    }
}

fn set_entity_span(ent: &mut tl::enums::MessageEntity, offset: i32, length: i32) {
    use tl::enums::MessageEntity as E;
    match ent {
        E::Unknown(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Mention(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Hashtag(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::BotCommand(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Url(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Email(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Bold(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Italic(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Code(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Pre(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::TextUrl(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::MentionName(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::InputMessageEntityMentionName(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Phone(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Cashtag(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Underline(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Strike(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::BankCard(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Spoiler(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::CustomEmoji(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::Blockquote(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::FormattedDate(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::DiffInsert(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::DiffReplace(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::DiffDelete(e) => {
            e.offset = offset;
            e.length = length;
        }
        E::TonAddress(e) => {
            e.offset = offset;
            e.length = length;
        }
    }
}
