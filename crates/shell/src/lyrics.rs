//! Offline-cached synced lyrics (word-synced LyricsPlus `.elrc` + line-synced LRCLIB `.lrc`).
use smooth_platform as os;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::{Duration, Instant};

const RETRY_COOLDOWN: Duration = Duration::from_secs(30);

#[derive(Clone, Debug, PartialEq)]
pub struct WordSpan {
    pub start_ms: i64,
    pub end_ms: i64,
    pub char_start: usize,
    pub char_end: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Line {
    pub time_ms: i64,
    pub text: String,
    pub words: Vec<WordSpan>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct LyricState {
    pub text: String,
    pub progress: f32,
    pub has_word_sync: bool,
}

struct Cached {
    lines: Vec<Line>,
    has_word_sync: bool,
}

struct FetchResult {
    key: String,
    elrc: Option<String>,
    lrc: Option<String>,
}

pub struct Lyrics {
    cache: HashMap<String, Cached>,
    in_flight: HashSet<String>,
    last_try: HashMap<String, Instant>,
    last_track: String,
    tx: Sender<FetchResult>,
    rx: Receiver<FetchResult>,
    dir: PathBuf,
}

impl Lyrics {
    pub fn new(data_dir: PathBuf) -> Self {
        let dir = data_dir.join("lyrics_cache");
        let _ = std::fs::create_dir_all(&dir);
        let (tx, rx) = mpsc::channel();
        Self {
            cache: HashMap::new(),
            in_flight: HashSet::new(),
            last_try: HashMap::new(),
            last_track: String::new(),
            tx,
            rx,
            dir,
        }
    }

    pub fn track_key(title: &str, artist: &str) -> String {
        format!("{}||{}", artist.trim().to_lowercase(), title.trim().to_lowercase())
    }

    fn hash_hex(key: &str) -> String {
        // Stable FNV-1a 64-bit hash so any Unicode track/artist maps to a safe filename.
        let mut h: u64 = 0xcbf29ce484222325;
        for b in key.as_bytes() {
            h ^= *b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        format!("{h:016x}")
    }

    fn lrc_file(&self, key: &str) -> PathBuf {
        self.dir.join(format!("{}.lrc", Self::hash_hex(key)))
    }

    fn elrc_file(&self, key: &str) -> PathBuf {
        self.dir.join(format!("{}.elrc", Self::hash_hex(key)))
    }

    /// Drains any completed background downloads and saves hits to disk.
    pub fn poll(&mut self) -> bool {
        let mut updated = false;
        while let Ok(res) = self.rx.try_recv() {
            self.in_flight.remove(&res.key);
            if let Some(elrc) = res.elrc.as_deref().filter(|s| !s.trim().is_empty()) {
                let lines = parse_lrc(elrc);
                if lines.iter().any(|l| !l.words.is_empty()) {
                    let _ = std::fs::write(self.elrc_file(&res.key), elrc.as_bytes());
                    if let Some(lrc) = res.lrc.as_deref().filter(|s| !s.trim().is_empty()) {
                        let _ = std::fs::write(self.lrc_file(&res.key), lrc.as_bytes());
                    }
                    self.cache.insert(res.key, Cached { lines, has_word_sync: true });
                    updated = true;
                    continue;
                }
            }
            if let Some(lrc) = res.lrc.as_deref().filter(|s| !s.trim().is_empty()) {
                let lines = parse_lrc(lrc);
                if !lines.is_empty() {
                    let _ = std::fs::write(self.lrc_file(&res.key), lrc.as_bytes());
                    self.cache.insert(res.key, Cached { lines, has_word_sync: false });
                    updated = true;
                }
            }
        }
        updated
    }

    /// Ensures lyrics for the track are loaded from memory/disk or fetched in the background.
    /// Always retries fetching when a track has no cached lyrics yet (on track change or after cooldown).
    pub fn resolve_track(&mut self, title: &str, artist: &str, duration_sec: f64, pos_sec: f64) -> LyricState {
        if title.trim().is_empty() {
            return LyricState::default();
        }
        let key = Self::track_key(title, artist);
        if key != self.last_track {
            // Track changed: allow an immediate fresh check if it isn't cached yet.
            self.last_try.remove(&key);
            self.last_track = key.clone();
        }
        if !self.cache.contains_key(&key) {
            let elrc_path = self.elrc_file(&key);
            if let Ok(raw) = std::fs::read_to_string(&elrc_path) {
                let lines = parse_lrc(&raw);
                if lines.iter().any(|l| !l.words.is_empty()) {
                    self.cache.insert(key.clone(), Cached { lines, has_word_sync: true });
                }
            }
        }
        if !self.cache.contains_key(&key) {
            let lrc_path = self.lrc_file(&key);
            if let Ok(raw) = std::fs::read_to_string(&lrc_path) {
                let lines = parse_lrc(&raw);
                if !lines.is_empty() {
                    self.cache.insert(key.clone(), Cached { lines, has_word_sync: false });
                }
            }
        }
        if let Some(c) = self.cache.get(&key) {
            return resolve(&c.lines, (pos_sec.max(0.0) * 1000.0) as i64, (duration_sec.max(0.0) * 1000.0) as i64, c.has_word_sync);
        }
        let can_retry = self.last_try.get(&key).is_none_or(|t| t.elapsed() >= RETRY_COOLDOWN);
        if can_retry && self.in_flight.insert(key.clone()) {
            self.last_try.insert(key.clone(), Instant::now());
            let tx = self.tx.clone();
            let title = title.to_string();
            let artist = artist.to_string();
            let dur_sec = duration_sec;
            os::util::thread("lyrics", move || {
                let (elrc, lrc) = fetch_best(&title, &artist, dur_sec);
                let _ = tx.send(FetchResult { key, elrc, lrc });
            });
        }
        LyricState::default()
    }
}

/// Parses standard LRC `[mm:ss.xx]` and enhanced word-synced `<mm:ss.xx>` timestamps.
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
        let (text, words) = parse_word_body(rest);
        for ts in stamps {
            out.push(Line { time_ms: ts, text: text.clone(), words: words.clone() });
        }
    }
    out.sort_by_key(|l| l.time_ms);
    let mut clean: Vec<Line> = Vec::with_capacity(out.len());
    for cur in out {
        if !cur.text.is_empty() {
            clean.push(cur);
        } else if let Some(prev) = clean.last() {
            if cur.time_ms > prev.time_ms + 2500 && !prev.text.is_empty() {
                clean.push(Line { time_ms: cur.time_ms, text: "♪".into(), words: vec![] });
            }
        }
    }
    clean
}

fn parse_word_body(body: &str) -> (String, Vec<WordSpan>) {
    if !body.contains('<') {
        return (body.trim().to_string(), vec![]);
    }
    let mut clean = String::new();
    let mut tokens: Vec<(i64, usize, usize)> = Vec::new();
    let mut trailing_close: Option<i64> = None;
    let mut active_ts: Option<i64> = None;
    let mut rest = body;

    while let Some(lt) = rest.find('<') {
        let prefix = &rest[..lt];
        if !prefix.is_empty() {
            if let Some(ts) = active_ts {
                let c0 = clean.chars().count();
                clean.push_str(prefix);
                let c1 = clean.chars().count();
                tokens.push((ts, c0, c1));
            } else {
                clean.push_str(prefix);
            }
        }
        let after = &rest[lt + 1..];
        let Some(gt) = after.find('>') else {
            clean.push_str(&rest[lt..]);
            rest = "";
            break;
        };
        let tag = &after[..gt];
        if let Some(ts) = parse_tag(tag) {
            active_ts = Some(ts);
        } else {
            clean.push('<');
            clean.push_str(tag);
            clean.push('>');
        }
        rest = &after[gt + 1..];
    }
    if !rest.is_empty() {
        if let Some(ts) = active_ts {
            let c0 = clean.chars().count();
            clean.push_str(rest);
            let c1 = clean.chars().count();
            tokens.push((ts, c0, c1));
        } else {
            clean.push_str(rest);
        }
    } else if let Some(ts) = active_ts {
        trailing_close = Some(ts);
    }

    let trim_left = clean.chars().take_while(|c| c.is_whitespace()).count();
    let final_clean = clean.trim().to_string();
    let final_len = final_clean.chars().count();
    let mut spans = Vec::with_capacity(tokens.len());
    for (i, &(s_ms, c0, c1)) in tokens.iter().enumerate() {
        let e_ms = if i + 1 < tokens.len() {
            tokens[i + 1].0
        } else {
            trailing_close.filter(|&e| e > s_ms).unwrap_or(s_ms + 420)
        };
        let start = c0.saturating_sub(trim_left).min(final_len);
        let end = c1.saturating_sub(trim_left).clamp(start, final_len);
        if end > start {
            spans.push(WordSpan { start_ms: s_ms, end_ms: e_ms.max(s_ms + 40), char_start: start, char_end: end });
        }
    }
    (final_clean, spans)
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

fn format_tag_ms(ms: i64) -> String {
    let total = ms.max(0);
    let min = total / 60_000;
    let sec = (total / 1000) % 60;
    let cs = (total % 1000) / 10;
    format!("{min:02}:{sec:02}.{cs:02}")
}

/// Binary-search lookup for active line and smooth duration/word progress (`0.0..=1.0`).
pub fn resolve(lines: &[Line], pos_ms: i64, duration_ms: i64, has_word_sync: bool) -> LyricState {
    if lines.is_empty() {
        return LyricState::default();
    }
    let idx = lines.partition_point(|l| l.time_ms <= pos_ms);
    if idx == 0 {
        return LyricState::default();
    }
    let cur = &lines[idx - 1];
    let start_ms = cur.time_ms;
    let end_ms = if idx < lines.len() {
        lines[idx].time_ms
    } else if duration_ms > start_ms {
        duration_ms
    } else {
        start_ms + 4500
    };
    let span = (end_ms - start_ms).max(450) as f32;

    if !cur.words.is_empty() {
        let char_len = cur.text.chars().count().max(1) as f32;
        let cursor = word_char_cursor(&cur.words, pos_ms, cur.text.chars().count());
        return LyricState { text: cur.text.clone(), progress: (cursor / char_len).clamp(0.0, 1.0), has_word_sync: true };
    }

    // Plain LRC fallback: cadence-weighted progress across ~90% of the line's duration.
    let progress = ((pos_ms - start_ms) as f32 / (span * 0.90).max(350.0)).clamp(0.0, 1.0);
    LyricState { text: cur.text.clone(), progress, has_word_sync }
}

fn word_char_cursor(words: &[WordSpan], pos_ms: i64, text_len: usize) -> f32 {
    if words.is_empty() {
        return 0.0;
    }
    if pos_ms < words[0].start_ms {
        return words[0].char_start as f32;
    }
    for w in words {
        if pos_ms < w.start_ms {
            return w.char_start as f32;
        }
        if pos_ms <= w.end_ms {
            let dur = (w.end_ms - w.start_ms).max(40) as f32;
            let wf = ((pos_ms - w.start_ms) as f32 / dur).clamp(0.0, 1.0);
            return w.char_start as f32 + (w.char_end - w.char_start) as f32 * wf;
        }
    }
    text_len as f32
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

/// Fetches best available lyrics: tries word-synced LyricsPlus first, then line-synced LRCLIB.
fn fetch_best(title: &str, artist: &str, dur_sec: f64) -> (Option<String>, Option<String>) {
    if let Some((elrc, plain)) = fetch_lyricsplus(title, artist, dur_sec) {
        return (Some(elrc), Some(plain));
    }
    (None, fetch_lrclib(title, artist, dur_sec))
}

fn fetch_lyricsplus(title: &str, artist: &str, dur_sec: f64) -> Option<(String, String)> {
    let hosts = ["https://lyricsplus.prjktla.my.id/v2/lyrics/get", "https://lyricsplus.binimum.org/v2/lyrics/get"];
    for base in hosts {
        let mut url = format!("{base}?title={}", enc(title));
        if !artist.trim().is_empty() {
            url.push_str("&artist=");
            url.push_str(&enc(artist));
        }
        if dur_sec > 0.0 {
            url.push_str(&format!("&duration={}", dur_sec.round() as i64));
        }
        let Ok(body) = os::web::get(&url) else { continue };
        let Ok(serde_json::Value::Object(root)) = serde_json::from_str::<serde_json::Value>(&body) else { continue };
        if !root.get("type").and_then(|v| v.as_str()).is_some_and(|t| t.eq_ignore_ascii_case("Word")) {
            continue;
        }
        let Some(lines) = root.get("lyrics").and_then(|v| v.as_array()).filter(|a| !a.is_empty()) else { continue };
        let meta = root.get("metadata").and_then(|v| v.as_object());
        let mt = meta.and_then(|m| m.get("title")).and_then(|v| v.as_str()).unwrap_or(title);
        let ma = meta.and_then(|m| m.get("artist")).and_then(|v| v.as_str()).unwrap_or(artist);
        let md = meta
            .and_then(|m| m.get("durationMs").and_then(|v| v.as_f64()).map(|ms| ms / 1000.0).or_else(|| m.get("duration").and_then(|v| v.as_f64())))
            .unwrap_or(-1.0);
        if (!mt.is_empty() || !ma.is_empty()) && !is_strict_match(title, artist, dur_sec, mt, ma, md) {
            continue;
        }

        let mut elrc = String::new();
        let mut plain = String::new();
        let mut word_lines = 0usize;
        for (i, item) in lines.iter().enumerate() {
            let Some(o) = item.as_object() else { continue };
            let Some(line_start) = o.get("time").and_then(|v| v.as_i64()).filter(|&t| t >= 0) else { continue };
            let line_text = o.get("text").and_then(|v| v.as_str()).unwrap_or("");
            if i < 3 && line_start < 8500 && line_text.contains('/') {
                continue;
            }
            let Some(syls) = o.get("syllabus").and_then(|v| v.as_array()).filter(|a| !a.is_empty()) else { continue };
            let tag = format!("[{}]", format_tag_ms(line_start));
            elrc.push_str(&tag);
            plain.push_str(&tag);
            let mut last_end = line_start;
            for s in syls {
                let Some(so) = s.as_object() else { continue };
                let st = so.get("time").and_then(|v| v.as_i64()).unwrap_or(last_end);
                let dur = so.get("duration").and_then(|v| v.as_i64()).unwrap_or(240).max(40);
                let txt = so.get("text").and_then(|v| v.as_str()).unwrap_or("");
                if txt.is_empty() {
                    continue;
                }
                elrc.push('<');
                elrc.push_str(&format_tag_ms(st));
                elrc.push('>');
                elrc.push_str(txt);
                plain.push_str(txt);
                last_end = st + dur;
            }
            elrc.push('<');
            elrc.push_str(&format_tag_ms(last_end));
            elrc.push_str(">\r\n");
            plain.push_str("\r\n");
            word_lines += 1;
        }
        if word_lines >= 2 {
            return Some((elrc, plain));
        }
    }
    None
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
    if let Ok(body) = os::web::get(&url) {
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
    let body = os::web::get(&search).ok()?;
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
