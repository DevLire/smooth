//! Offline-cached synced lyrics (LRC) fetched from LRCLIB.
use smooth_platform as os;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, Sender};

#[derive(Clone, Debug, PartialEq)]
pub struct Line {
    pub time_ms: i64,
    pub text: String,
}

pub struct Lyrics {
    cache: HashMap<String, Vec<Line>>,
    in_flight: HashSet<String>,
    missed: HashSet<String>,
    tx: Sender<(String, Option<String>)>,
    rx: Receiver<(String, Option<String>)>,
    dir: PathBuf,
}

impl Lyrics {
    pub fn new(data_dir: PathBuf) -> Self {
        let dir = data_dir.join("lyrics_cache");
        let _ = std::fs::create_dir_all(&dir);
        let (tx, rx) = mpsc::channel();
        Self { cache: HashMap::new(), in_flight: HashSet::new(), missed: HashSet::new(), tx, rx, dir }
    }

    pub fn track_key(title: &str, artist: &str) -> String {
        format!("{}||{}", artist.trim().to_lowercase(), title.trim().to_lowercase())
    }

    fn cache_file(&self, key: &str) -> PathBuf {
        // Stable FNV-1a 64-bit hash so any Unicode track/artist maps to a safe filename.
        let mut h: u64 = 0xcbf29ce484222325;
        for b in key.as_bytes() {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        self.dir.join(format!("{h:016x}.lrc"))
    }

    /// Drains any completed background downloads and saves hits to disk.
    pub fn poll(&mut self) -> bool {
        let mut updated = false;
        while let Ok((key, res)) = self.rx.try_recv() {
            self.in_flight.remove(&key);
            match res {
                Some(raw) if !raw.trim().is_empty() => {
                    let lines = parse_lrc(&raw);
                    if !lines.is_empty() {
                        let _ = std::fs::write(self.cache_file(&key), raw.as_bytes());
                        self.cache.insert(key, lines);
                        updated = true;
                    } else {
                        self.missed.insert(key);
                    }
                }
                _ => {
                    self.missed.insert(key);
                }
            }
        }
        updated
    }

    /// Ensures lyrics for the track are loaded from memory/disk or requested in the background.
    pub fn active_line(&mut self, title: &str, artist: &str, duration_sec: f64, pos_sec: f64) -> String {
        if title.trim().is_empty() {
            return String::new();
        }
        let key = Self::track_key(title, artist);
        if !self.cache.contains_key(&key) {
            let path = self.cache_file(&key);
            if let Ok(raw) = std::fs::read_to_string(&path) {
                let lines = parse_lrc(&raw);
                if !lines.is_empty() {
                    self.cache.insert(key.clone(), lines);
                }
            }
        }
        if let Some(lines) = self.cache.get(&key) {
            return resolve(lines, (pos_sec.max(0.0) * 1000.0) as i64);
        }
        if !self.missed.contains(&key) && self.in_flight.insert(key.clone()) {
            let tx = self.tx.clone();
            let title = title.to_string();
            let artist = artist.to_string();
            let dur_sec = duration_sec;
            os::util::thread("lyrics", move || {
                let found = fetch_lrclib(&title, &artist, dur_sec);
                let _ = tx.send((key, found));
            });
        }
        String::new()
    }
}

/// Parses standard LRC `[mm:ss.xx]` / `[mm:ss.xxx]` timestamps (handles multiple tags per line).
pub fn parse_lrc(raw: &str) -> Vec<Line> {
    let mut out = Vec::new();
    for row in raw.lines() {
        let mut rest = row;
        let mut stamps = Vec::new();
        while let Some(after_open) = rest.strip_prefix('[') {
            let Some(close) = after_open.find(']') else { break };
            let tag = &after_open[..close];
            let Some(ts) = parse_tag(tag) else { break };
            stamps.push(ts);
            rest = &after_open[close + 1..];
        }
        if stamps.is_empty() {
            continue;
        }
        let text = strip_word_tags(rest).trim().to_string();
        for ts in stamps {
            out.push(Line { time_ms: ts, text: text.clone() });
        }
    }
    out.sort_by_key(|l| l.time_ms);
    let mut clean: Vec<Line> = Vec::with_capacity(out.len());
    for cur in out {
        if !cur.text.is_empty() {
            clean.push(cur);
        } else if let Some(prev) = clean.last() {
            if cur.time_ms > prev.time_ms + 2500 && !prev.text.is_empty() {
                clean.push(Line { time_ms: cur.time_ms, text: "♪".into() });
            }
        }
    }
    clean
}

fn parse_tag(tag: &str) -> Option<i64> {
    let (min_s, sec_s) = tag.split_once(':')?;
    let min: i64 = min_s.parse().ok()?;
    let (sec_part, frac_part) = match sec_s.split_once('.').or_else(|| sec_s.split_once(':')) {
        Some((s, f)) => (s, f),
        None => (sec_s, ""),
    };
    let sec: i64 = sec_part.parse().ok()?;
    let ms = match frac_part.len() {
        0 => 0,
        1 => frac_part.parse::<i64>().ok()? * 100,
        2 => frac_part.parse::<i64>().ok()? * 10,
        _ => frac_part[..3].parse::<i64>().ok()?,
    };
    Some(min * 60_000 + sec * 1000 + ms)
}

fn strip_word_tags(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut in_tag = false;
    for ch in s.chars() {
        match ch {
            '<' => in_tag = true,
            '>' if in_tag => in_tag = false,
            _ if !in_tag => out.push(ch),
            _ => {}
        }
    }
    out
}

/// Binary-search lookup for the active lyric line at `pos_ms`.
pub fn resolve(lines: &[Line], pos_ms: i64) -> String {
    if lines.is_empty() {
        return String::new();
    }
    let idx = lines.partition_point(|l| l.time_ms <= pos_ms);
    if idx == 0 {
        String::new()
    } else {
        lines[idx - 1].text.clone()
    }
}

fn enc(s: &str) -> String {
    smooth_core::search::encode(s)
}

fn normalize_key(s: &str) -> String {
    s.to_lowercase()
        .chars()
        .map(|c| if c.is_alphanumeric() || c.is_whitespace() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn strip_title_noise(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut depth = 0usize;
    for ch in s.chars() {
        match ch {
            '(' | '[' => depth += 1,
            ')' | ']' if depth > 0 => depth -= 1,
            _ if depth == 0 => out.push(ch),
            _ => {}
        }
    }
    if let Some((head, tail)) = out.split_once(" - ") {
        let t = tail.to_lowercase();
        if ["remaster", "live", "acoustic", "radio", "edit", "version", "feat"].iter().any(|k| t.contains(k)) {
            return head.trim().to_string();
        }
    }
    out.trim().to_string()
}

fn is_strict_match(target_title: &str, target_artist: &str, target_sec: f64, cand_title: &str, cand_artist: &str, cand_sec: f64) -> bool {
    if target_sec > 0.0 && cand_sec > 0.0 && (cand_sec - target_sec).abs() > 15.0 {
        return false;
    }
    let tt = normalize_key(&strip_title_noise(target_title));
    let tc = normalize_key(&strip_title_noise(cand_title));
    if tt.is_empty() || tc.is_empty() {
        return false;
    }
    let title_ok = tc == tt || (tt.len() >= 4 && tc.starts_with(&(tt.clone() + " ")) && tc.len() <= tt.len() + 14);
    if !title_ok {
        return false;
    }
    let at = normalize_key(target_artist);
    let ac = normalize_key(cand_artist);
    if !at.is_empty() {
        if ac.is_empty() {
            return false;
        }
        if ac == at {
            return true;
        }
        let split_artists = |s: &str| -> Vec<String> {
            s.replace(" feat ", ",")
                .replace(" ft ", ",")
                .replace(" & ", ",")
                .replace(" x ", ",")
                .replace(';', ",")
                .replace('/', ",")
                .split(',')
                .map(|p| p.trim().to_string())
                .filter(|p| !p.is_empty())
                .collect()
        };
        let cp = split_artists(&ac);
        let tp = split_artists(&at);
        return cp.iter().any(|c| tp.iter().any(|t| c == t));
    }
    true
}

fn fetch_lrclib(title: &str, artist: &str, dur_sec: f64) -> Option<String> {
    // 1. Exact lookup via /api/get
    let mut url = format!("https://lrclib.net/api/get?track_name={}", enc(title));
    if !artist.trim().is_empty() {
        url.push_str("&artist_name=");
        url.push_str(&enc(artist));
    }
    if dur_sec > 0.0 {
        url.push_str(&format!("&duration={}", dur_sec.round() as i64));
    }
    if let Ok(body) = os::http::get(&url) {
        if let Ok(serde_json::Value::Object(obj)) = serde_json::from_str::<serde_json::Value>(&body) {
            if let Some(s) = obj.get("syncedLyrics").and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()) {
                return Some(s.to_string());
            }
        }
    }

    // 2. Fallback strict search via /api/search
    let mut search = format!("https://lrclib.net/api/search?track_name={}", enc(title));
    if !artist.trim().is_empty() {
        search.push_str("&artist_name=");
        search.push_str(&enc(artist));
    }
    let body = os::http::get(&search).ok()?;
    let serde_json::Value::Array(arr) = serde_json::from_str::<serde_json::Value>(&body).ok()? else { return None };
    let mut best: Option<(f64, String)> = None;
    let tt = normalize_key(title);
    let at = normalize_key(artist);
    for item in arr {
        let Some(o) = item.as_object() else { continue };
        let Some(synced) = o.get("syncedLyrics").and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()) else { continue };
        let ct = o.get("trackName").and_then(|v| v.as_str()).unwrap_or("");
        let ca = o.get("artistName").and_then(|v| v.as_str()).unwrap_or("");
        let cd = o.get("duration").and_then(|v| v.as_f64()).unwrap_or(-1.0);
        if !is_strict_match(title, artist, dur_sec, ct, ca, cd) {
            continue;
        }
        let mut score = 100.0;
        if normalize_key(ct) == tt {
            score += 40.0;
        }
        if !at.is_empty() && normalize_key(ca) == at {
            score += 40.0;
        }
        if dur_sec > 0.0 && cd > 0.0 {
            score -= (cd - dur_sec).abs() * 2.0;
        }
        if best.as_ref().is_none_or(|(b, _)| score > *b) {
            best = Some((score, synced.to_string()));
        }
    }
    best.map(|(_, s)| s)
}
