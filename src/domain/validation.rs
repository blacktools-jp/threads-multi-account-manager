use std::collections::HashSet;

use chrono::{DateTime, Duration, Utc};
use url::Url;

pub const TEXT_MAX_CHARS: usize = 500;
pub const LINKS_MAX: usize = 5;
pub const THREAD_ITEMS_MAX: usize = 10;
pub const CAROUSEL_ITEMS_MAX: usize = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostType {
    Single,
    Carousel,
    Thread,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemInput {
    pub text: String,
    pub media_asset_ids: Vec<String>,
    pub media_alt_texts: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostInput {
    pub account_id: String,
    pub post_type: PostType,
    pub items: Vec<ItemInput>,
    pub scheduled_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidationIssue {
    pub field: String,
    pub reason: String,
}

impl std::fmt::Display for ValidationIssue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.field, self.reason)
    }
}

pub fn validate_post(
    input: &PostInput,
    account_active: bool,
    now: DateTime<Utc>,
) -> Result<(), Vec<ValidationIssue>> {
    let mut issues = Vec::new();
    if !account_active {
        issues.push(issue("account_id", "account status must be active"));
    }
    if input.account_id.trim().is_empty() {
        issues.push(issue("account_id", "is required"));
    }
    match input.post_type {
        PostType::Single if input.items.len() != 1 => {
            issues.push(issue("items", "single posts require exactly 1 item"))
        }
        PostType::Carousel if input.items.len() != 1 => issues.push(issue(
            "items",
            "carousel posts require exactly 1 parent item",
        )),
        PostType::Thread if !(1..=THREAD_ITEMS_MAX).contains(&input.items.len()) => {
            issues.push(issue(
                "items",
                format!("must contain 1 to {THREAD_ITEMS_MAX} items"),
            ))
        }
        _ => {}
    }
    if input.post_type == PostType::Carousel {
        let media_count = input
            .items
            .first()
            .map_or(0, |item| item.media_asset_ids.len());
        if !(2..=CAROUSEL_ITEMS_MAX).contains(&media_count) {
            issues.push(issue(
                "items[0].media_asset_ids",
                format!("carousel requires 2 to {CAROUSEL_ITEMS_MAX} media assets"),
            ));
        }
    }
    if input.post_type == PostType::Single
        && input
            .items
            .first()
            .is_some_and(|item| item.media_asset_ids.len() > 1)
    {
        issues.push(issue(
            "items[0].media_asset_ids",
            "single posts may contain at most 1 media asset",
        ));
    }
    for (index, item) in input.items.iter().enumerate() {
        let media_present = if input.post_type == PostType::Carousel {
            true
        } else {
            !item.media_asset_ids.is_empty()
        };
        validate_item(item, index, media_present, &mut issues);
    }
    match input.scheduled_at {
        Some(at) if at < now + Duration::minutes(1) => issues.push(issue(
            "scheduled_at",
            "must be at least 1 minute in the future",
        )),
        Some(at) if at > now + Duration::days(365) => {
            issues.push(issue("scheduled_at", "must be within 1 year"))
        }
        _ => {}
    }
    if issues.is_empty() {
        Ok(())
    } else {
        Err(issues)
    }
}

fn validate_item(
    item: &ItemInput,
    index: usize,
    media_present: bool,
    issues: &mut Vec<ValidationIssue>,
) {
    let field = format!("items[{index}].text");
    let chars = item.text.chars().count();
    if chars > TEXT_MAX_CHARS {
        issues.push(issue(
            &field,
            format!("{chars} chars (max {TEXT_MAX_CHARS})"),
        ));
    }
    if !media_present && item.text.trim().is_empty() {
        issues.push(issue(&field, "text is required when media is empty"));
    }
    if item.media_alt_texts.len() > item.media_asset_ids.len() {
        issues.push(issue(
            &format!("items[{index}].media_alt_texts"),
            "must not contain more entries than media_asset_ids",
        ));
    }
    for (media_index, alt_text) in item.media_alt_texts.iter().enumerate() {
        let chars = alt_text.chars().count();
        if chars > 1_000 {
            issues.push(issue(
                &format!("items[{index}].media_alt_texts[{media_index}]"),
                format!("{chars} chars (max 1000)"),
            ));
        }
    }
    let links = unique_urls(&item.text);
    if links.len() > LINKS_MAX {
        issues.push(issue(
            &field,
            format!("{} unique links (max {LINKS_MAX})", links.len()),
        ));
    }
}

fn unique_urls(text: &str) -> HashSet<String> {
    text.split_whitespace()
        .filter_map(|word| {
            let candidate = word.trim_matches(|character: char| {
                matches!(
                    character,
                    '<' | '>' | '(' | ')' | '[' | ']' | ',' | '.' | ';' | ':' | '!' | '?'
                )
            });
            if !(candidate.starts_with("https://") || candidate.starts_with("http://")) {
                return None;
            }
            Url::parse(candidate).ok().map(|url| url.to_string())
        })
        .collect()
}

fn issue(field: &str, reason: impl Into<String>) -> ValidationIssue {
    ValidationIssue {
        field: field.to_owned(),
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(text: &str) -> PostInput {
        PostInput {
            account_id: "account".to_owned(),
            post_type: PostType::Single,
            items: vec![ItemInput {
                text: text.to_owned(),
                media_asset_ids: Vec::new(),
                media_alt_texts: Vec::new(),
            }],
            scheduled_at: None,
        }
    }

    #[test]
    fn text_boundary_counts_unicode_scalars_and_links_are_unique() {
        let now = Utc::now();
        assert!(validate_post(&input(&"あ".repeat(500)), true, now).is_ok());
        assert!(validate_post(&input(&"🧵".repeat(501)), true, now).is_err());
        let links = "https://example.com https://example.com/a https://example.com/b https://example.com/c https://example.com/d https://example.com/e";
        assert!(validate_post(&input(links), true, now).is_err());
        let duplicates = "https://example.com https://example.com";
        assert!(validate_post(&input(duplicates), true, now).is_ok());
    }

    #[test]
    fn carousel_schedule_and_inactive_account_boundaries_are_checked() {
        let now = Utc::now();
        let mut post = input("");
        post.post_type = PostType::Carousel;
        post.items[0].media_asset_ids = vec!["a".to_owned()];
        post.scheduled_at = Some(now + Duration::seconds(30));
        let errors = validate_post(&post, false, now).expect_err("invalid carousel and schedule");
        assert!(errors.iter().any(|error| error.field == "account_id"));
        assert!(
            errors
                .iter()
                .any(|error| error.field == "items[0].media_asset_ids")
        );
        assert!(errors.iter().any(|error| error.field == "scheduled_at"));

        let mut valid_carousel = input("");
        valid_carousel.post_type = PostType::Carousel;
        valid_carousel.items[0].media_asset_ids = (0..20).map(|index| index.to_string()).collect();
        assert!(validate_post(&valid_carousel, true, now).is_ok());
        valid_carousel.items[0]
            .media_asset_ids
            .push("21".to_owned());
        assert!(validate_post(&valid_carousel, true, now).is_err());
    }

    #[test]
    fn single_post_rejects_multiple_media_assets_and_alt_text_over_1000_chars() {
        let now = Utc::now();
        let mut post = input("caption");
        post.items[0].media_asset_ids = vec!["a".to_owned(), "b".to_owned()];
        let errors = validate_post(&post, true, now).expect_err("single cannot be a carousel");
        assert!(errors.iter().any(|error| {
            error.field == "items[0].media_asset_ids" && error.reason.contains("at most 1")
        }));

        let mut post = input("");
        post.items[0].media_asset_ids = vec!["a".to_owned()];
        post.items[0].media_alt_texts = vec!["あ".repeat(1_001)];
        let errors = validate_post(&post, true, now).expect_err("alt text limit");
        assert!(errors.iter().any(|error| {
            error.field == "items[0].media_alt_texts[0]" && error.reason.contains("max 1000")
        }));
    }
}
