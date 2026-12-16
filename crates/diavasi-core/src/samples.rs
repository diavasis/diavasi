//! Process-local samples for the operator API.
//!
//! Rates, the last adapter error, and the sealed-run rows-left estimate live
//! here. None of it is written to the store. A restart starts from empty rings.

use std::collections::{HashMap, VecDeque};

use crate::core::SourceError;

/// Samples kept per group. One per second for a minute.
pub const RING_CAP: usize = 60;
/// Short rate window.
pub const RATE_WINDOW_SHORT_MS: u64 = 5_000;
/// Long rate window.
pub const RATE_WINDOW_LONG_MS: u64 = 60_000;
/// Last-error text cap, on a character boundary.
pub const ERROR_MESSAGE_CAP: usize = 200;

/// Per-second rates over the short and long windows.
///
/// A window with fewer than two samples is zero. The rate is the counter
/// delta divided by the time between the oldest and newest sample inside the
/// window, not by the nominal window length. A counter that moves backwards
/// is zero until the ring is restarted.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Rates {
    /// Fetched records per second over 5 seconds.
    pub fetched_per_sec_5: f64,
    /// Fetched records per second over 60 seconds.
    pub fetched_per_sec_60: f64,
    /// Delivered records per second over 5 seconds.
    pub delivered_per_sec_5: f64,
    /// Delivered records per second over 60 seconds.
    pub delivered_per_sec_60: f64,
    /// Acked records per second over 5 seconds.
    pub acked_per_sec_5: f64,
    /// Acked records per second over 60 seconds.
    pub acked_per_sec_60: f64,
}

impl Default for Rates {
    fn default() -> Self {
        Self {
            fetched_per_sec_5: 0.0,
            fetched_per_sec_60: 0.0,
            delivered_per_sec_5: 0.0,
            delivered_per_sec_60: 0.0,
            acked_per_sec_5: 0.0,
            acked_per_sec_60: 0.0,
        }
    }
}

#[derive(Debug, Clone)]
struct Slot {
    at_ms: u64,
    fetched: u64,
    delivered: u64,
    acked: u64,
}

/// Most recent adapter error for one group. Not durable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LastError {
    /// `transient`, `contract`, `missing`, `version_mismatch`, `throttled`,
    /// or an object error class when that was what the adapter recorded.
    pub class: String,
    /// Unix milliseconds.
    pub at_ms: u64,
    /// Redacted and capped.
    pub message: String,
}

/// Cached sealed-run estimate. `value` is `None` when the adapter could not
/// count. The control plane reads this and does not start a count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowsLeftSample {
    /// When the runtime published this estimate.
    pub at_ms: u64,
    /// Records between the committed cursor and the boundary, when known.
    pub value: Option<u64>,
}

/// One group's rings and the last error.
#[derive(Debug, Default)]
pub struct OperatorBook {
    rings: HashMap<String, VecDeque<Slot>>,
    errors: HashMap<String, LastError>,
    rows_left: HashMap<String, RowsLeftSample>,
}

impl OperatorBook {
    /// Push one sample. A counter below the previous sample clears the ring
    /// and starts again, so a reused group id does not report a negative rate.
    pub fn sample(&mut self, group: &str, now_ms: u64, fetched: u64, delivered: u64, acked: u64) {
        let ring = self.rings.entry(group.to_string()).or_default();
        if let Some(prev) = ring.back() {
            if fetched < prev.fetched || delivered < prev.delivered || acked < prev.acked {
                ring.clear();
            }
        }
        ring.push_back(Slot {
            at_ms: now_ms,
            fetched,
            delivered,
            acked,
        });
        while ring.len() > RING_CAP {
            ring.pop_front();
        }
    }

    /// Rates at `now_ms`. An unknown group is all zeros.
    pub fn rates(&self, group: &str, now_ms: u64) -> Rates {
        let Some(ring) = self.rings.get(group) else {
            return Rates::default();
        };
        Rates {
            fetched_per_sec_5: window_rate(ring, now_ms, RATE_WINDOW_SHORT_MS, |s| s.fetched),
            fetched_per_sec_60: window_rate(ring, now_ms, RATE_WINDOW_LONG_MS, |s| s.fetched),
            delivered_per_sec_5: window_rate(ring, now_ms, RATE_WINDOW_SHORT_MS, |s| s.delivered),
            delivered_per_sec_60: window_rate(ring, now_ms, RATE_WINDOW_LONG_MS, |s| s.delivered),
            acked_per_sec_5: window_rate(ring, now_ms, RATE_WINDOW_SHORT_MS, |s| s.acked),
            acked_per_sec_60: window_rate(ring, now_ms, RATE_WINDOW_LONG_MS, |s| s.acked),
        }
    }

    /// How many samples this group holds. Tests check the cap.
    #[cfg(test)]
    pub fn len(&self, group: &str) -> usize {
        self.rings.get(group).map(|ring| ring.len()).unwrap_or(0)
    }

    /// Drop every sample for a deleted group.
    pub fn forget(&mut self, group: &str) {
        self.rings.remove(group);
        self.errors.remove(group);
        self.rows_left.remove(group);
    }

    /// Remember the latest adapter error. The message is redacted and capped.
    pub fn note_error(&mut self, group: &str, class: &str, at_ms: u64, message: &str) {
        self.errors.insert(
            group.to_string(),
            LastError {
                class: class.to_string(),
                at_ms,
                message: redact_message(message),
            },
        );
    }

    /// The last error, if this process has seen one.
    pub fn last_error(&self, group: &str) -> Option<LastError> {
        self.errors.get(group).cloned()
    }

    /// Publish a rows-left estimate from the group runtime.
    pub fn set_rows_left(&mut self, group: &str, at_ms: u64, value: Option<u64>) {
        self.rows_left
            .insert(group.to_string(), RowsLeftSample { at_ms, value });
    }

    /// The runtime's cached estimate.
    pub fn rows_left(&self, group: &str) -> Option<RowsLeftSample> {
        self.rows_left.get(group).copied()
    }
}

fn window_rate(slots: &VecDeque<Slot>, now_ms: u64, window_ms: u64, pick: fn(&Slot) -> u64) -> f64 {
    let start = now_ms.saturating_sub(window_ms);
    let mut chosen: Vec<&Slot> = slots
        .iter()
        .filter(|slot| slot.at_ms >= start && slot.at_ms <= now_ms)
        .collect();
    if chosen.len() < 2 {
        return 0.0;
    }
    chosen.sort_by_key(|slot| slot.at_ms);
    let oldest = chosen[0];
    let newest = chosen[chosen.len() - 1];
    let elapsed = newest.at_ms.saturating_sub(oldest.at_ms);
    let before = pick(oldest);
    let after = pick(newest);
    if after < before || elapsed == 0 {
        return 0.0;
    }
    (after - before) as f64 / (elapsed as f64 / 1000.0)
}

/// Ack rate from `(at_ms, cumulative acks)` samples.
pub fn per_sec(samples: &[(u64, u64)], now_ms: u64, window_ms: u64) -> f64 {
    let start = now_ms.saturating_sub(window_ms);
    let chosen: Vec<&(u64, u64)> = samples
        .iter()
        .filter(|(at, _)| *at >= start && *at <= now_ms)
        .collect();
    if chosen.len() < 2 {
        return 0.0;
    }
    let oldest = chosen[0];
    let newest = chosen[chosen.len() - 1];
    let elapsed = newest.0.saturating_sub(oldest.0);
    if newest.1 < oldest.1 || elapsed == 0 {
        return 0.0;
    }
    (newest.1 - oldest.1) as f64 / (elapsed as f64 / 1000.0)
}

/// Wire name of a [`SourceError`].
pub fn source_error_class(err: &SourceError) -> &'static str {
    match err {
        SourceError::Transient(_) => "transient",
        SourceError::Contract(_) => "contract",
        SourceError::Missing(_) => "missing",
        SourceError::VersionMismatch(_) => "version_mismatch",
        SourceError::Throttled(_) => "throttled",
    }
}

/// Strip URL userinfo and credential assignments, then cap the length.
///
/// `postgres://user:pass@host/db` becomes `postgres://***@host/db`.
/// A key from the credential list, followed by `=` or `:`, has its value
/// replaced with `***`. A quoted value includes the spaces inside the quotes.
/// `Bearer <token>` becomes `Bearer ***`.
pub fn redact_message(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < bytes.len() {
        let boundary = i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
        if boundary && bytes[i..].len() >= 7 && bytes[i..i + 7].eq_ignore_ascii_case(b"bearer ") {
            out.push_str("Bearer ***");
            i += 7;
            while i < bytes.len() && !bytes[i].is_ascii_whitespace() {
                i += 1;
            }
            continue;
        }
        if boundary {
            if let Some((key, end)) = credential_assignment(bytes, i) {
                out.push_str(key);
                out.push_str("=***");
                i = end;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    cap_chars(&redact_userinfo(&out), ERROR_MESSAGE_CAP)
}

/// A credential key at `i`, and the index just past its value.
fn credential_assignment(bytes: &[u8], i: usize) -> Option<(&'static str, usize)> {
    const KEYS: &[&str] = &[
        "secret_key",
        "access_key",
        "api_key",
        "apikey",
        "password",
        "passwd",
        "pgpassword",
        "authorization",
        "secret",
        "token",
        "pwd",
    ];
    for key in KEYS {
        if bytes.len() - i < key.len()
            || !bytes[i..i + key.len()].eq_ignore_ascii_case(key.as_bytes())
        {
            continue;
        }
        let mut j = i + key.len();
        while j < bytes.len() && bytes[j] == b' ' {
            j += 1;
        }
        if j >= bytes.len() || (bytes[j] != b'=' && bytes[j] != b':') {
            continue;
        }
        j += 1;
        while j < bytes.len() && bytes[j] == b' ' {
            j += 1;
        }
        if j < bytes.len() && (bytes[j] == b'\'' || bytes[j] == b'"') {
            let quote = bytes[j];
            j += 1;
            while j < bytes.len() && bytes[j] != quote {
                j += 1;
            }
            if j < bytes.len() {
                j += 1;
            }
        } else {
            while j < bytes.len() && !bytes[j].is_ascii_whitespace() {
                j += 1;
            }
        }
        return Some((*key, j));
    }
    None
}

fn redact_userinfo(input: &str) -> String {
    let mut out = String::new();
    let mut rest = input;
    while let Some(idx) = rest.find("://") {
        out.push_str(&rest[..idx + 3]);
        rest = &rest[idx + 3..];
        let end = rest.find(['/', '?', ' ', '\n', '\t']).unwrap_or(rest.len());
        let authority = &rest[..end];
        if let Some(at) = authority.rfind('@') {
            out.push_str("***@");
            out.push_str(&authority[at + 1..]);
        } else {
            out.push_str(authority);
        }
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

fn cap_chars(input: &str, max_chars: usize) -> String {
    input.chars().take(max_chars).collect()
}

/// Unix milliseconds, or zero when the clock is before the epoch.
pub fn system_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rates_are_zero_until_two_samples_exist() {
        let mut book = OperatorBook::default();
        assert_eq!(book.rates("g", 0), Rates::default());
        book.sample("g", 0, 0, 0, 0);
        assert_eq!(book.rates("g", 0).fetched_per_sec_5, 0.0);
        book.sample("g", 5_000, 50, 40, 30);
        let rates = book.rates("g", 5_000);
        assert!((rates.fetched_per_sec_5 - 10.0).abs() < 1e-9);
        assert!((rates.delivered_per_sec_5 - 8.0).abs() < 1e-9);
        assert!((rates.acked_per_sec_5 - 6.0).abs() < 1e-9);
        assert!((rates.fetched_per_sec_60 - 10.0).abs() < 1e-9);
    }

    #[test]
    fn the_long_window_keeps_samples_the_short_window_drops() {
        let mut book = OperatorBook::default();
        book.sample("g", 10_000, 0, 0, 0);
        book.sample("g", 60_000, 50, 0, 0);
        book.sample("g", 65_000, 70, 0, 0);
        let rates = book.rates("g", 65_000);
        assert!((rates.fetched_per_sec_5 - 4.0).abs() < 1e-9);
        assert!((rates.fetched_per_sec_60 - 70.0 / 55.0).abs() < 1e-9);
    }

    #[test]
    fn a_backwards_counter_restarts_the_ring() {
        let mut book = OperatorBook::default();
        book.sample("g", 0, 100, 0, 0);
        book.sample("g", 1_000, 110, 0, 0);
        book.sample("g", 2_000, 10, 0, 0);
        assert_eq!(book.len("g"), 1);
        assert_eq!(book.rates("g", 2_000).fetched_per_sec_5, 0.0);
        book.sample("g", 3_000, 20, 0, 0);
        assert!((book.rates("g", 3_000).fetched_per_sec_5 - 10.0).abs() < 1e-9);
    }

    #[test]
    fn the_ring_drops_the_oldest_past_the_cap_and_forget_clears_it() {
        let mut book = OperatorBook::default();
        for i in 0..=RING_CAP {
            book.sample("g", i as u64 * 1_000, i as u64, 0, 0);
        }
        assert_eq!(book.len("g"), RING_CAP);
        book.forget("g");
        assert_eq!(book.len("g"), 0);
        assert_eq!(book.rates("g", 99_000), Rates::default());
    }

    #[test]
    fn redaction_strips_userinfo_secrets_and_caps_on_a_character() {
        let url = redact_message("dial postgres://user:pass@host/db now");
        assert!(!url.contains("user:pass"), "{url}");
        assert!(url.contains("postgres://***@host/db"), "{url}");
        let secret = redact_message("password=hunter2 next");
        assert!(!secret.contains("hunter2"), "{secret}");
        assert!(secret.contains("password=***"), "{secret}");
        for (raw, leaked) in [
            ("password='a b'", "a b"),
            ("password: x", "x"),
            ("token=abc", "abc"),
            ("api_key=abc", "abc"),
            ("pwd=abc", "abc"),
            ("PGPASSWORD=abc", "abc"),
            ("Bearer hunter2", "hunter2"),
        ] {
            let redacted = redact_message(raw);
            assert!(!redacted.contains(leaked), "{raw} -> {redacted}");
        }
        let token = redact_message("secret=abc def");
        assert!(!token.contains("abc"), "{token}");
        let long = format!("{}é{}", "a".repeat(199), "b".repeat(20));
        let capped = redact_message(&long);
        assert_eq!(capped.chars().count(), ERROR_MESSAGE_CAP);
        assert!(capped.ends_with('é'), "{capped}");
    }

    #[test]
    fn source_error_class_names_match_the_variant() {
        assert_eq!(
            source_error_class(&SourceError::Transient("x".into())),
            "transient"
        );
        assert_eq!(
            source_error_class(&SourceError::Contract("x".into())),
            "contract"
        );
        assert_eq!(
            source_error_class(&SourceError::Missing("x".into())),
            "missing"
        );
        assert_eq!(
            source_error_class(&SourceError::VersionMismatch("x".into())),
            "version_mismatch"
        );
        assert_eq!(
            source_error_class(&SourceError::Throttled("x".into())),
            "throttled"
        );
    }
}
