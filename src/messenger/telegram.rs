use crate::http::HttpClient;
use crate::messenger::Messenger;
use crate::messenger::configuration::{MessengerConfig, MessengerImplementation};
use anyhow::Result;
use anyhow::anyhow;
use async_trait::async_trait;
use serde_derive::Serialize;

pub struct Telegram {
    client: HttpClient,
}

impl Telegram {
    pub fn new(client: HttpClient) -> Self {
        Self { client }
    }

    async fn send_message(
        &self,
        config: &MessengerConfig,
        markdown: &str,
        disable_notification: bool,
    ) -> Result<()> {
        let chat_id = match &config.implementation {
            Some(MessengerImplementation::Telegram { chat_id }) => chat_id,
            _ => panic!("assert: messenger implementation should be validated at configuration"),
        };
        let mut url = config.url.clone();
        url.query_pairs_mut().clear();
        let url: crate::http::Uri = url.as_str().parse()?;
        let text = markdown_v2(markdown);
        let body =
            TelegramRequestBody::new(chat_id, &text, Some("MarkdownV2"), disable_notification);
        let (_, resp) = self.client.post_json(url.clone(), vec![], &body).await?;
        tracing::debug!("{:?}", resp);
        if resp.status() == 400 {
            // Telegram refuses the whole message when its markup doesn't parse (e.g. an unbalanced `*` in an error text). The
            // notification matters more than its formatting: send the same text once more as plain text.
            tracing::warn!(
                "telegram refused the markdown of a message, sending it as plain text: response {:?}",
                resp
            );
            let body = TelegramRequestBody::new(chat_id, markdown, None, disable_notification);
            let (_, resp) = self.client.post_json(url, vec![], &body).await?;
            if resp.status() == 400 {
                tracing::error!("incorrect telegram configuration: response {:?}", resp);
                return Err(anyhow!("incorrect telegram configuration"));
            }
            if resp.status() != 200 {
                tracing::error!("telegram error response {:?}", resp);
                return Err(anyhow!("telegram error"));
            }
            return Ok(());
        }
        if resp.status() != 200 {
            tracing::error!("telegram error response {:?}", resp);
            return Err(anyhow!("telegram error"));
        }
        Ok(())
    }
}

// Characters that MarkdownV2 reserves outside of code and link addresses: each must be escaped with `\` to appear as itself.
const MARKDOWN_V2_RESERVED: &str = "_*[]()~`>#+-=|{}.!\\";

/// Goral's messages use a small Markdown subset: `*bold*`, `` `code` `` and `[text](url)`. Telegram's MarkdownV2 refuses a message
/// with any other reserved character left unescaped (`.`, `-`, `_`, ...), so those are escaped and the three markers are kept.
fn markdown_v2(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len() + text.len() / 4);
    push_markdown_v2(&chars, &mut out);
    out
}

fn push_markdown_v2(chars: &[char], out: &mut String) {
    let mut i = 0;
    while let Some(&c) = chars.get(i) {
        let rest = chars.get(i + 1..).unwrap_or_default();
        match c {
            '`' => {
                if let Some(end) = rest.iter().position(|&x| x == '`') {
                    out.push('`');
                    for &x in rest.get(..end).unwrap_or_default() {
                        if x == '\\' {
                            out.push('\\');
                        }
                        out.push(x);
                    }
                    out.push('`');
                    i += end + 2;
                    continue;
                }
            }
            '*' => {
                if let Some(end) = rest.iter().position(|&x| x == '*')
                    && end > 0
                {
                    out.push('*');
                    push_markdown_v2(rest.get(..end).unwrap_or_default(), out);
                    out.push('*');
                    i += end + 2;
                    continue;
                }
            }
            '[' => {
                if let Some((label_end, url_end)) = link_bounds(rest) {
                    out.push('[');
                    push_markdown_v2(rest.get(..label_end).unwrap_or_default(), out);
                    out.push_str("](");
                    for &x in rest.get(label_end + 2..url_end).unwrap_or_default() {
                        if x == ')' || x == '\\' {
                            out.push('\\');
                        }
                        out.push(x);
                    }
                    out.push(')');
                    i += url_end + 2;
                    continue;
                }
            }
            _ => {}
        }
        if MARKDOWN_V2_RESERVED.contains(c) {
            out.push('\\');
        }
        out.push(c);
        i += 1;
    }
}

/// For `text](url)` (the part after `[`): the index of `]` and of the `)` that closes the address, counting nested parentheses.
fn link_bounds(rest: &[char]) -> Option<(usize, usize)> {
    let label_end = rest.iter().position(|&x| x == ']')?;
    if rest.get(label_end + 1) != Some(&'(') {
        return None;
    }
    let mut depth = 0_usize;
    for (offset, &x) in rest.get(label_end + 2..)?.iter().enumerate() {
        match x {
            '(' => depth += 1,
            ')' if depth == 0 => return Some((label_end, label_end + 2 + offset)),
            ')' => depth -= 1,
            _ => {}
        }
    }
    None
}

#[derive(Debug, Serialize)]
struct TelegramRequestBody<'a> {
    chat_id: &'a str,
    text: &'a str,
    // None = plain text
    #[serde(skip_serializing_if = "Option::is_none")]
    parse_mode: Option<&'a str>,
    disable_notification: bool,
}

impl<'a> TelegramRequestBody<'a> {
    fn new(
        chat_id: &'a str,
        text: &'a str,
        parse_mode: Option<&'a str>,
        disable_notification: bool,
    ) -> Self {
        Self {
            chat_id,
            text,
            disable_notification,
            parse_mode,
        }
    }
}

#[async_trait]
impl Messenger for Telegram {
    async fn send_info(&self, config: &MessengerConfig, markdown: &str) -> Result<()> {
        self.send_message(config, format!("🟢 {markdown}").as_str(), true)
            .await
    }

    async fn send_warning(&self, config: &MessengerConfig, markdown: &str) -> Result<()> {
        self.send_message(config, format!("🟡 {markdown}").as_str(), false)
            .await
    }

    async fn send_error(&self, config: &MessengerConfig, markdown: &str) -> Result<()> {
        self.send_message(config, format!("🔴 {markdown}").as_str(), false)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::{Body, run_server, to_body};
    use crate::notifications::Sender;
    use http_body_util::BodyExt;
    use hyper::{Request, Response, StatusCode};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::sync::{broadcast, mpsc};
    use url::Url;

    #[test]
    fn rule_message_is_escaped_outside_code_and_link_address() {
        let text = "*local-1.example*: Rule `if /:disk_use value > 0.9 then warn` triggered for value `0.9866`\n\
            [spreadsheet](https://docs.google.com/spreadsheets/d/x_y/edit#gid=1&range=A2) may be created a bit later. \
            Sending via configured messenger failed.";
        let expected = "*local\\-1\\.example*: Rule `if /:disk_use value > 0.9 then warn` triggered for value `0.9866`\n\
            [spreadsheet](https://docs.google.com/spreadsheets/d/x_y/edit#gid=1&range=A2) may be created a bit later\\. \
            Sending via configured messenger failed\\.";
        assert_eq!(markdown_v2(text), expected);
    }

    #[test]
    fn every_reserved_character_outside_markup_is_escaped() {
        assert_eq!(
            markdown_v2("a_b [c] (d) ~ > # + - = | { } . ! \\"),
            "a\\_b \\[c\\] \\(d\\) \\~ \\> \\# \\+ \\- \\= \\| \\{ \\} \\. \\! \\\\"
        );
    }

    #[test]
    fn unbalanced_markers_are_escaped() {
        assert_eq!(markdown_v2("2 * 3 = `6"), "2 \\* 3 \\= \\`6");
        assert_eq!(markdown_v2("**"), "\\*\\*");
        assert_eq!(markdown_v2("[text](no end"), "\\[text\\]\\(no end");
    }

    #[test]
    fn code_and_link_address_keep_their_content() {
        assert_eq!(markdown_v2("`a\\b.c`"), "`a\\\\b.c`");
        assert_eq!(
            markdown_v2("[wiki (page)](https://x.org/a_(b)) ok"),
            "[wiki \\(page\\)](https://x.org/a_(b\\)) ok"
        );
    }

    // Telegram answers 400 when the markup doesn't parse: this test server does so for every MarkdownV2 message.
    async fn markdown_refusing_router(
        req: Request<hyper::body::Incoming>,
        _: Sender,
        received: Arc<Mutex<Vec<serde_json::Value>>>,
    ) -> Result<Response<Body>, hyper::Error> {
        let body = req.into_body().collect().await?.to_bytes();
        let json: serde_json::Value =
            serde_json::from_slice(&body).expect("test assert: telegram request body is json");
        let has_markup = json.get("parse_mode").is_some();
        received
            .lock()
            .expect("test assert: lock is not poisoned")
            .push(json);
        let status = if has_markup {
            StatusCode::BAD_REQUEST
        } else {
            StatusCode::OK
        };
        Ok(Response::builder()
            .status(status)
            .body(to_body(b"{}".to_vec()))
            .expect("test assert: static response"))
    }

    #[tokio::test]
    async fn refused_markdown_is_sent_again_as_plain_text() {
        let received = Arc::new(Mutex::new(vec![]));
        let (tx, _rx) = mpsc::channel(1);
        let (_shutdown, shutdown_rx) = broadcast::channel(1);
        run_server(
            ([127, 0, 0, 1], 53270).into(),
            "telegram-test",
            Sender::new(tx, "test"),
            shutdown_rx,
            received.clone(),
            markdown_refusing_router,
        )
        .await;
        tokio::time::sleep(Duration::from_millis(10)).await; // some time for server to start

        let telegram = Telegram::new(HttpClient::lousy(1024, false, Duration::from_millis(10)));
        let config = MessengerConfig {
            implementation: Some(MessengerImplementation::Telegram {
                chat_id: "1".to_string(),
            }),
            url: Url::parse("http://127.0.0.1:53270/botTOKEN/sendMessage")
                .expect("test assert: static url"),
            send_rules_update_error: false,
            send_google_append_error: false,
        };
        telegram
            .send_warning(&config, "disk *1*: 98.7%")
            .await
            .expect("test assert: the plain text resend succeeds");

        let received = received.lock().expect("test assert: lock is not poisoned");
        assert_eq!(received.len(), 2);
        assert_eq!(
            received.first().and_then(|r| r.get("text")),
            Some(&serde_json::json!("🟡 disk *1*: 98\\.7%"))
        );
        assert_eq!(
            received.first().and_then(|r| r.get("parse_mode")),
            Some(&serde_json::json!("MarkdownV2"))
        );
        assert_eq!(
            received.get(1).and_then(|r| r.get("text")),
            Some(&serde_json::json!("🟡 disk *1*: 98.7%"))
        );
        assert_eq!(received.get(1).and_then(|r| r.get("parse_mode")), None);
    }
}
