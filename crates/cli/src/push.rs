//! Sends alerts to a web address, such as that of a push service for a phone or of a chat.
//!
//! Sending has a thread of its own. An address that does not answer never holds up the collector.

use serde::Deserialize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

/// The address, if it is not in the configuration file. It often has a key in it.
pub const URL_VARIABLE: &str = "TP_ALERT_URL";
/// Alerts that can wait. If there are more, they are only in `alerts.jsonl`.
const QUEUE: usize = 100;
/// The wait after a failure. It doubles with every further one.
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(300);
/// How long the end waits for the alerts before it.
const LAST_ALERTS: Duration = Duration::from_secs(3);

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlertConfig {
    url: Option<String>,
    #[serde(default)]
    format: Format,
}

/// What the service at the address expects.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Format {
    /// The alert itself.
    #[default]
    Text,
    /// `{"text": "the alert"}`.
    Json,
}

impl Format {
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    fn body(self, alert: &str) -> (&'static str, String) {
        match self {
            Format::Text => ("text/plain; charset=utf-8", alert.into()),
            Format::Json => ("application/json", serde_json::json!({ "text": alert }).to_string()),
        }
    }
}

/// Why an alert could not be sent, and how many seconds the service asked to wait.
pub struct NotSent {
    pub why: String,
    pub wait_s: Option<u32>,
}

/// Sends one alert.
type Post = Box<dyn FnMut(&str) -> Result<(), NotSent> + Send>;

impl AlertConfig {
    pub fn open(&self) -> Result<Post, String> {
        let url = self.url.clone().or_else(|| std::env::var(URL_VARIABLE).ok()).ok_or_else(|| {
            format!("[alerts] needs an address: set `url`, or {URL_VARIABLE} in the environment")
        })?;
        connect(url, self.format)
    }
}

#[cfg(feature = "tls")]
fn connect(url: String, format: Format) -> Result<Post, String> {
    let client = tp_collector::PostClient::new(url);
    Ok(Box::new(move |alert| {
        let (kind, body) = format.body(alert);
        match client.post(kind, &body) {
            Ok(answer) if (200..300).contains(&answer.status) => Ok(()),
            Ok(answer) => {
                Err(NotSent { why: format!("HTTP {}", answer.status), wait_s: answer.retry_after_s })
            }
            Err(why) => Err(NotSent { why, wait_s: None }),
        }
    }))
}

#[cfg(not(feature = "tls"))]
fn connect(_: String, _: Format) -> Result<Post, String> {
    Err(crate::collect::NEEDS_TLS.into())
}

pub struct Push {
    queue: SyncSender<Item>,
    left_out: AtomicU64,
    trouble: Arc<Mutex<Option<String>>>,
}

enum Item {
    Alert(String),
    /// Everything before this has been sent.
    Mark(SyncSender<()>),
}

impl Push {
    pub fn start(send: Post) -> Self {
        Push::with_pause(send, FIRST_PAUSE)
    }

    fn with_pause(mut send: Post, first: Duration) -> Self {
        let (queue, items) = sync_channel(QUEUE);
        let trouble = Arc::new(Mutex::new(None));
        let tell = trouble.clone();
        std::thread::spawn(move || {
            for item in items {
                let alert = match item {
                    Item::Alert(alert) => alert,
                    Item::Mark(sent) => {
                        let _ = sent.send(());
                        continue;
                    }
                };
                let mut pause = first;
                while let Err(NotSent { why, wait_s }) = send(&alert) {
                    *tell.lock().unwrap_or_else(PoisonError::into_inner) = Some(why);
                    std::thread::sleep(pause.max(Duration::from_secs(wait_s.unwrap_or(0).into())));
                    pause = (pause * 2).min(LONGEST_PAUSE);
                }
            }
        });
        Push { queue, left_out: AtomicU64::new(0), trouble }
    }

    pub fn alert(&self, text: String) {
        if self.queue.try_send(Item::Alert(text)).is_err() {
            self.left_out.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// What went wrong since the last call.
    pub fn trouble(&self) -> Option<String> {
        let why = self.trouble.lock().unwrap_or_else(PoisonError::into_inner).take();
        match self.left_out.swap(0, Ordering::Relaxed) {
            0 => why,
            count => Some(format!("{count} left out, because {QUEUE} are waiting")),
        }
    }

    /// Waits until everything is sent, but only a moment if that is not possible. Call it at the end.
    pub fn finish(&self) {
        let (mark, sent) = sync_channel(1);
        if self.queue.try_send(Item::Mark(mark)).is_ok() {
            let _ = sent.recv_timeout(LAST_ALERTS);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::sync::mpsc::channel;

    const SHORT: Duration = Duration::from_millis(1);

    #[test]
    fn an_alert_is_sent_again_until_it_arrives_and_the_order_stays() {
        let (arrived, all) = channel();
        let mut refusals = 3;
        let send = move |alert: &str| {
            if refusals > 0 {
                refusals -= 1;
                return Err(NotSent { why: "HTTP 503".into(), wait_s: None });
            }
            arrived.send(alert.to_string()).unwrap();
            Ok(())
        };
        let push = Push::with_pause(Box::new(send), SHORT);
        push.alert("first".into());
        push.alert("second".into());
        push.finish();
        assert_eq!(all.try_iter().collect::<Vec<_>>(), ["first", "second"]);
        assert_eq!(push.trouble().as_deref(), Some("HTTP 503"));
        assert_eq!(push.trouble(), None, "it was told");
    }

    /// The first alert never gets through, and the caller goes on.
    #[test]
    fn a_service_that_does_not_answer_holds_up_nobody() {
        let (reached, is_reached) = channel();
        let (_keep, never) = channel::<()>();
        let send = move |_: &str| {
            reached.send(()).unwrap();
            let _ = never.recv();
            Ok(())
        };
        let push = Push::with_pause(Box::new(send), SHORT);
        push.alert("0".into());
        is_reached.recv().unwrap();
        for n in 0..QUEUE + 2 {
            push.alert(n.to_string());
        }
        assert_eq!(push.trouble().as_deref(), Some("2 left out, because 100 are waiting"));
    }
}
