//! Adaptive quote-distance learner (bot-strategy#1093): `shadow` records,
//! `live` sets the quoting offset within bounded arms.
//!
//! Fixed offset rules overfit in the offline sim (`adapt_report.md`), so the
//! runtime learns which quote distance pays best per market and per time
//! window from its own round trips. In this version the learner only
//! *records* what it would choose: nothing here can change the live offset.
//! The runtime keeps quoting with `ARCUS_VOL_QUOTE_OFFSET_BPS` /
//! `ARCUS_VOL_SESSION_OFFSET_BPS`; the learner's recommendation goes to the
//! journal (`kind: "learner"`) and `status.json` only.
//!
//! LIVE mode (owner 2026-10-19, `ARCUS_VOL_LEARNER=live`): the learner's pick
//! sets the offset for the current window, chosen only among
//! `live_arms` (default 5/8/12 bp, never below `LIVE_MIN_OFFSET_BPS` = 3 bp), at most
//! once per `decide_every_ms` per window, with a hysteresis so a marginally
//! better arm does not flap the quotes. Untried live arms are explored first
//! for `min_hours` quoting hours each; the markout guard (widen-only) and the
//! stop exclusion apply as in shadow. Every decision is appended to
//! `live_log`, which the runtime uses to attribute fills to the arm that was
//! actually quoting. The runtime's stops, DMS, blackouts and KILL_SWITCH all
//! take precedence (they pull quotes whatever the offset), and with no
//! decision the configured offsets are used. Scores carry over from shadow
//! (same `learner.json`), so live starts warm.
//!
//! Model
//! - Context = time window of the market's day, in New York time (the
//!   runtime is one market): `off` (20:00–04:00 ET on weekdays), `pre`
//!   (04:00–09:30), `cash` (09:30–16:00), `after` (16:00–20:00) and
//!   `weekend` (Friday 20:00 ET → Sunday 20:00 ET).
//! - Arms = candidate offsets (bp). A round trip (first fill out of flat →
//!   back to flat / dust) is attributed to the arm live at its entry fill
//!   and the window of that fill.
//! - Reward rate per arm = (net $ + point value × volume) per quoting hour.
//!   Points are ~proportional to volume (≈60 pt per $1M on 2026-10-07), so
//!   `point_value_per_m` turns volume into $ at an assumed $/point; a wider
//!   arm that trades rarely and a tight one that trades often but bleeds are
//!   compared on the same $/hour scale. Statistics decay exponentially in
//!   wall time (half-life `half_life_h`).
//! - Policy (deterministic UCB): arms below an exploration floor of quoting
//!   hours are recommended first; otherwise rate + `ucb_c`/√hours. Guards:
//!   when the window's recent entry markouts (60 s) average below
//!   `guard_bps`, only offsets ≥ the live one are eligible (widen-only, the
//!   QQQ lesson); an arm live when the daily stop tripped is excluded for
//!   `breach_hours`.
//! - In shadow mode only the live arm accrues data, so other arms stay
//!   "explore" until a live mode plays them. The point of the shadow phase is
//!   to check attribution, the guards and the stats against the journal.

use std::collections::{BTreeMap, VecDeque};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::session::new_york_utc_offset_secs;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LearnerMode {
    Off,
    Shadow,
    Live,
}

/// The tightest offset a live arm may have. Owner 2026-10-19: 2/3 bp cost too
/// much per point, so the floor was 5 bp; owner 2026-11-04: lowered to 3 bp
/// for the learner verification (deploy/arcus_vol/LEARNER_VERIFY_PREREG.md),
/// where 3 bp is the fixed off-hours offset SPY has quoted since 2026-10-26.
pub const LIVE_MIN_OFFSET_BPS: f64 = 3.0;
/// Cap on `live_log` entries kept in the persisted state.
const MAX_LIVE_LOG: usize = 5_000;

impl LearnerMode {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim() {
            "off" | "" => Ok(LearnerMode::Off),
            "shadow" => Ok(LearnerMode::Shadow),
            "live" => Ok(LearnerMode::Live),
            other => Err(format!("{other} is not off|shadow|live")),
        }
    }
}

/// `ARCUS_VOL_LEARNER*` settings.
#[derive(Debug, Clone, PartialEq)]
pub struct LearnerSettings {
    pub mode: LearnerMode,
    /// Candidate offsets in bp, ascending.
    pub arms: Vec<f64>,
    pub half_life_h: f64,
    /// Assumed $ value of the points earned per $1M of volume.
    pub point_value_per_m: f64,
    /// An arm with fewer quoting hours than max(`min_hours`,
    /// `explore_floor` × hours / arms) in its window is explored first.
    pub min_hours: f64,
    pub explore_floor: f64,
    pub ucb_c: f64,
    pub guard_bps: f64,
    pub guard_n: usize,
    pub breach_hours: f64,
    /// Offsets that were live in the past, for attributing journal history:
    /// (from_ms, off-session offset, session offset), ascending.
    pub history: Vec<(u64, f64, f64)>,
    /// LIVE: the arms the learner may quote with (a subset of `arms`, each
    /// ≥ `LIVE_MIN_OFFSET_BPS`), ascending.
    pub live_arms: Vec<f64>,
    /// LIVE: minimum time between two decisions in one window.
    pub decide_every_ms: u64,
    /// LIVE: an exploiting switch needs the new arm's rate to beat the
    /// current arm's by this many $ per quoting hour.
    pub hysteresis_per_h: f64,
}

impl LearnerSettings {
    pub fn off() -> Self {
        LearnerSettings {
            mode: LearnerMode::Off,
            arms: vec![2.0, 3.0, 5.0, 8.0, 12.0],
            half_life_h: 7.0 * 24.0,
            point_value_per_m: 15.0,
            min_hours: 2.0,
            explore_floor: 0.1,
            ucb_c: 1.0,
            guard_bps: -1.0,
            guard_n: 20,
            breach_hours: 24.0,
            history: Vec::new(),
            live_arms: vec![5.0, 8.0, 12.0],
            decide_every_ms: 3_600_000,
            hysteresis_per_h: 0.5,
        }
    }

    /// `"2026-10-03T20:36:00Z=2/2,2026-10-05T10:19:00Z=2/5"`: from each
    /// instant on, the off-session / session offsets that were live.
    pub fn parse_history(raw: &str) -> Result<Vec<(u64, f64, f64)>, String> {
        let mut out = Vec::new();
        for part in raw.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let (ts, offs) = part
                .split_once('=')
                .ok_or_else(|| format!("{part}: expected <RFC3339>=<off>/<session>"))?;
            let t = chrono::DateTime::parse_from_rfc3339(ts.trim())
                .map_err(|e| format!("{ts}: {e}"))?
                .timestamp_millis() as u64;
            let (o, s) = offs
                .split_once('/')
                .ok_or_else(|| format!("{offs}: expected <off>/<session>"))?;
            let o: f64 = o.trim().parse().map_err(|_| format!("{o}: not a number"))?;
            let s: f64 = s.trim().parse().map_err(|_| format!("{s}: not a number"))?;
            out.push((t, o, s));
        }
        out.sort_by_key(|x| x.0);
        Ok(out)
    }

    /// The offset live at `ts_ms` per `history`, `None` before its first entry.
    pub fn history_arm(&self, ts_ms: u64) -> Option<f64> {
        let w = window_at(ts_ms);
        self.history
            .iter()
            .rev()
            .find(|(from, _, _)| *from <= ts_ms)
            .map(|(_, off, sess)| if w.in_venue_session() { *sess } else { *off })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Window {
    Off,
    Pre,
    Cash,
    After,
    Weekend,
}

impl Window {
    /// Inside the venue's 04:00–20:00 ET session (where the session offset
    /// applies), used only to attribute journal history.
    pub fn in_venue_session(self) -> bool {
        matches!(self, Window::Pre | Window::Cash | Window::After)
    }
}

/// The window of `utc_ms` in New York time (US DST via `session`).
pub fn window_at(utc_ms: u64) -> Window {
    let local = (utc_ms / 1_000) as i64 + new_york_utc_offset_secs(utc_ms);
    let sod = local.rem_euclid(86_400);
    // 1970-01-01 was a Thursday: 0 = Thu … 4 = Mon.
    let dow = (local.div_euclid(86_400) + 3).rem_euclid(7); // 0 Mon … 6 Sun
    const H4: i64 = 4 * 3_600;
    const H930: i64 = 9 * 3_600 + 1_800;
    const H16: i64 = 16 * 3_600;
    const H20: i64 = 20 * 3_600;
    let weekend = dow == 5 || (dow == 6 && sod < H20) || (dow == 4 && sod >= H20);
    if weekend {
        return Window::Weekend;
    }
    if !(H4..H20).contains(&sod) {
        Window::Off
    } else if sod < H930 {
        Window::Pre
    } else if sod < H16 {
        Window::Cash
    } else {
        Window::After
    }
}

fn arm_key(offset: f64) -> String {
    let r = (offset * 100.0).round() / 100.0;
    if r.fract() == 0.0 {
        format!("{}", r as i64)
    } else {
        format!("{r}")
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ArmStats {
    pub trips: f64,
    pub vol: f64,
    pub net: f64,
    pub taker: f64,
    pub hours: f64,
    pub last_ms: u64,
}

impl ArmStats {
    fn decay_to(&mut self, now: u64, half_life_h: f64) {
        if self.last_ms != 0 && now > self.last_ms && half_life_h > 0.0 {
            let dt_h = (now - self.last_ms) as f64 / 3_600_000.0;
            let k = 0.5f64.powf(dt_h / half_life_h);
            self.trips *= k;
            self.vol *= k;
            self.net *= k;
            self.taker *= k;
            self.hours *= k;
        }
        self.last_ms = self.last_ms.max(now);
    }

    fn decayed(&self, now: u64, half_life_h: f64) -> ArmStats {
        let mut s = self.clone();
        s.decay_to(now, half_life_h);
        s
    }

    /// (net + point value × volume) per quoting hour.
    pub fn rate(&self, point_value_per_m: f64) -> Option<f64> {
        (self.hours > 0.0).then(|| (self.net + point_value_per_m * self.vol / 1e6) / self.hours)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ContextState {
    pub arms: BTreeMap<String, ArmStats>,
    /// Trips whose live offset is not known (history before `history`).
    pub unknown_trips: u64,
    pub trips: u64,
    /// Entry markouts (60 s, bp, + = favourable), newest last.
    pub markouts: VecDeque<f64>,
    /// Arm key → excluded until (ms).
    pub breaches: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Trip {
    pub start_ms: u64,
    pub window: Window,
    pub arm: Option<f64>,
    pub vol: f64,
    pub net: f64,
    pub taker: u32,
}

/// When a fill leaves the inventory flat: the runtime's own dust decision
/// (`VenueMin::is_dust` + a below-minimum rejection), so trip boundaries
/// match the runtime's. `From<f64>` = the notional fallback only.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct DustRule {
    /// The venue's smallest accepted base quantity, when known: below it is
    /// dust whatever the price (the notional fallback is then unused).
    pub min_qty: Option<f64>,
    /// Notional dust floor when the venue minimum is unknown.
    pub dust_usd: f64,
    /// A quantity the venue already refused to flatten (carried as dust).
    pub forced_qty: Option<f64>,
}

impl From<f64> for DustRule {
    fn from(dust_usd: f64) -> Self {
        DustRule {
            dust_usd,
            ..Default::default()
        }
    }
}

impl DustRule {
    pub fn is_dust(&self, inv: f64, px: f64) -> bool {
        let q = inv.abs();
        if q == 0.0 {
            return true;
        }
        if self
            .forced_qty
            .is_some_and(|f| (f - inv).abs() <= 1e-12 * f.abs().max(1.0))
        {
            return true;
        }
        match self.min_qty.filter(|m| *m > 0.0) {
            Some(min) => q < min,
            None => q * px.max(0.0) < self.dust_usd,
        }
    }
}

/// Persisted learner state (`learner.json` in the state dir).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct LearnerState {
    pub contexts: BTreeMap<Window, ContextState>,
    pub open: Option<Trip>,
    /// Entry fill id → window, for attributing its markout.
    pub entry_fills: VecDeque<(String, Window)>,
    /// Highest journal `seq` ingested (rows at or below are skipped);
    /// `None` = nothing yet (the journal's first row has `seq: 0`).
    #[serde(default)]
    pub seen_seq: Option<u64>,
    pub last_tick_ms: Option<u64>,
    pub last_emit_ms: u64,
    pub last_window: Option<Window>,
    pub breach_day: Option<String>,
    /// The arm live at the previous tick: the interval up to this tick is
    /// credited to it, not to an arm a decision just switched to (#406 P2).
    #[serde(default)]
    pub last_tick_arm: Option<f64>,
    /// LIVE: the arm chosen per window and when.
    #[serde(default)]
    pub live: BTreeMap<Window, LiveChoice>,
    /// LIVE: (from_ms, offset) for every decision, ascending, so fills are
    /// attributed to the arm that was quoting at their timestamp. `None` =
    /// the configured offset (no decision, e.g. after a fallback).
    #[serde(default)]
    pub live_log: Vec<(u64, Option<f64>)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiveChoice {
    pub offset_bps: f64,
    pub decided_ms: u64,
    pub reason: String,
}

/// One LIVE decision: the offset to quote with in the current window.
#[derive(Debug, Clone, PartialEq)]
pub struct LiveDecision {
    pub window: Window,
    pub offset_bps: f64,
    pub changed: bool,
    pub reason: &'static str,
    pub next_decision_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ArmView {
    pub offset_bps: f64,
    pub hours: f64,
    pub trips: f64,
    pub vol: f64,
    pub net: f64,
    pub rate: Option<f64>,
    pub eligible: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Recommendation {
    pub window: Window,
    pub live_offset_bps: Option<f64>,
    pub recommended_offset_bps: Option<f64>,
    pub reason: &'static str,
    pub trips_in_context: u64,
    pub unknown_trips: u64,
    pub markout_mean_bps: Option<f64>,
    pub arms: Vec<ArmView>,
}

pub struct Learner {
    pub settings: LearnerSettings,
    pub state: LearnerState,
}

fn num(v: &Value, k: &str) -> Option<f64> {
    match v.get(k)? {
        Value::String(s) => s.parse().ok(),
        Value::Number(n) => n.as_f64(),
        _ => None,
    }
}

const MAX_ENTRY_FILLS: usize = 500;
const EMIT_EVERY_MS: u64 = 3_600_000;
/// A tick gap longer than this is not counted as quoting time.
const MAX_TICK_GAP_MS: u64 = 60_000;

impl Learner {
    pub fn new(settings: LearnerSettings, state: LearnerState) -> Self {
        Learner { settings, state }
    }

    pub fn on(&self) -> bool {
        self.settings.mode != LearnerMode::Off
    }

    /// One journal row (`fill` or `markout`), live or replayed. `arm` is the
    /// offset live at the fill (the runtime's current one when live; the
    /// `history` one when replayed). Rows at or below `seen_seq` are skipped,
    /// so bootstrapping and live ingest can overlap.
    pub fn ingest(&mut self, row: &Value, arm: Option<f64>, dust: impl Into<DustRule>) {
        if let Some(seq) = row.get("seq").and_then(Value::as_u64) {
            if self.state.seen_seq.is_some_and(|seen| seq <= seen) {
                return;
            }
            self.state.seen_seq = Some(seq);
        }
        match row.get("kind").and_then(Value::as_str) {
            Some("fill") => self.ingest_fill(row, arm, dust.into()),
            Some("markout") => self.ingest_markout(row),
            _ => {}
        }
    }

    fn ingest_fill(&mut self, row: &Value, arm: Option<f64>, dust: DustRule) {
        let (Some(ts), Some(inv), Some(px), Some(notional)) = (
            row.get("ts_ms").and_then(Value::as_u64),
            num(row, "inventory"),
            num(row, "px"),
            num(row, "notional"),
        ) else {
            return;
        };
        let net = num(row, "realized").unwrap_or(0.0) - num(row, "fee").unwrap_or(0.0);
        let taker = row.get("role").and_then(Value::as_str) != Some("maker");
        if self.state.open.is_none() {
            let window = window_at(ts);
            self.state.open = Some(Trip {
                start_ms: ts,
                window,
                arm,
                vol: 0.0,
                net: 0.0,
                taker: 0,
            });
            if let Some(id) = row.get("fill_id").and_then(Value::as_str) {
                self.state.entry_fills.push_back((id.to_string(), window));
                while self.state.entry_fills.len() > MAX_ENTRY_FILLS {
                    self.state.entry_fills.pop_front();
                }
            }
        }
        let trip = self.state.open.as_mut().expect("open trip");
        trip.vol += notional;
        trip.net += net;
        trip.taker += u32::from(taker);
        if dust.is_dust(inv, px) {
            let trip = self.state.open.take().expect("open trip");
            self.close_trip(trip, ts);
        }
    }

    fn close_trip(&mut self, trip: Trip, now: u64) {
        let hl = self.settings.half_life_h;
        let ctx = self.state.contexts.entry(trip.window).or_default();
        ctx.trips += 1;
        match trip.arm {
            Some(a) => {
                let s = ctx.arms.entry(arm_key(a)).or_default();
                s.decay_to(now, hl);
                s.trips += 1.0;
                s.vol += trip.vol;
                s.net += trip.net;
                s.taker += f64::from(trip.taker);
            }
            None => ctx.unknown_trips += 1,
        }
    }

    fn ingest_markout(&mut self, row: &Value) {
        if row.get("horizon_s").and_then(Value::as_u64) != Some(60) {
            return;
        }
        let (Some(id), Some(bps)) = (row.get("fill_id").and_then(Value::as_str), num(row, "bps"))
        else {
            return;
        };
        let Some(window) = self
            .state
            .entry_fills
            .iter()
            .find(|(f, _)| f == id)
            .map(|(_, w)| *w)
        else {
            return;
        };
        let n = self.settings.guard_n;
        let ctx = self.state.contexts.entry(window).or_default();
        ctx.markouts.push_back(bps);
        while ctx.markouts.len() > n {
            ctx.markouts.pop_front();
        }
    }

    /// Quoting time for the arm live now (called every tick).
    pub fn on_tick(&mut self, now: u64, live: Option<f64>, quoting: bool) {
        self.on_tick_gap(now, live, quoting, MAX_TICK_GAP_MS);
    }

    fn on_tick_gap(&mut self, now: u64, live: Option<f64>, quoting: bool, max_gap_ms: u64) {
        let credited = self.state.last_tick_arm.or(live);
        if let (Some(prev), Some(a), true) = (self.state.last_tick_ms, credited, quoting) {
            let dt = now.saturating_sub(prev);
            if dt > 0 && dt <= max_gap_ms {
                let hl = self.settings.half_life_h;
                let s = self
                    .state
                    .contexts
                    .entry(window_at(now))
                    .or_default()
                    .arms
                    .entry(arm_key(a))
                    .or_default();
                s.decay_to(now, hl);
                s.hours += dt as f64 / 3_600_000.0;
            }
        }
        self.state.last_tick_ms = Some(now);
        self.state.last_tick_arm = live;
    }

    /// The daily stop tripped while `live` was quoting: exclude that arm in
    /// the current window for `breach_hours`. Once per UTC `day`.
    pub fn note_breach(&mut self, now: u64, live: Option<f64>, day: &str) {
        if self.state.breach_day.as_deref() == Some(day) {
            return;
        }
        self.state.breach_day = Some(day.to_string());
        let Some(a) = live else { return };
        let until = now + (self.settings.breach_hours * 3_600_000.0) as u64;
        self.state
            .contexts
            .entry(window_at(now))
            .or_default()
            .breaches
            .insert(arm_key(a), until);
    }

    pub fn recommend(&self, now: u64, live: Option<f64>) -> Recommendation {
        self.recommend_in(window_at(now), now, live)
    }

    pub fn recommend_in(&self, window: Window, now: u64, live: Option<f64>) -> Recommendation {
        self.recommend_among(window, now, live, &self.settings.arms)
    }

    /// `recommend_in` over the candidate offsets `candidates` only (LIVE
    /// uses `live_arms`; shadow scores every arm).
    pub fn recommend_among(
        &self,
        window: Window,
        now: u64,
        live: Option<f64>,
        candidates: &[f64],
    ) -> Recommendation {
        let s = &self.settings;
        let empty = ContextState::default();
        let ctx = self.state.contexts.get(&window).unwrap_or(&empty);
        let markout_mean = (ctx.markouts.len() >= 5)
            .then(|| ctx.markouts.iter().sum::<f64>() / ctx.markouts.len() as f64);
        let guard = markout_mean.is_some_and(|m| m < s.guard_bps);
        let mut arms: Vec<ArmView> = candidates
            .iter()
            .map(|&a| {
                let st = ctx
                    .arms
                    .get(&arm_key(a))
                    .map(|x| x.decayed(now, s.half_life_h))
                    .unwrap_or_default();
                let breached = ctx.breaches.get(&arm_key(a)).is_some_and(|&u| u > now);
                let widen_ok = !guard || live.is_none_or(|l| a >= l);
                ArmView {
                    offset_bps: a,
                    hours: st.hours,
                    trips: st.trips,
                    vol: st.vol,
                    net: st.net,
                    rate: st.rate(s.point_value_per_m),
                    eligible: !breached && widen_ok,
                }
            })
            .collect();
        arms.sort_by(|a, b| a.offset_bps.total_cmp(&b.offset_bps));
        let eligible: Vec<&ArmView> = arms.iter().filter(|a| a.eligible).collect();
        let (pick, reason) = if eligible.is_empty() {
            (live, "no_eligible_arm")
        } else {
            let total: f64 = eligible.iter().map(|a| a.hours).sum();
            let floor = s
                .min_hours
                .max(s.explore_floor * total / eligible.len() as f64);
            let under: Vec<&&ArmView> = eligible.iter().filter(|a| a.hours < floor).collect();
            if let Some(a) = under.iter().min_by(|x, y| {
                let dx = live.map_or(0.0, |l| (x.offset_bps - l).abs());
                let dy = live.map_or(0.0, |l| (y.offset_bps - l).abs());
                x.hours.total_cmp(&y.hours).then(dx.total_cmp(&dy))
            }) {
                (
                    Some(a.offset_bps),
                    if guard {
                        "explore_widen_only"
                    } else {
                        "explore"
                    },
                )
            } else {
                let best = eligible
                    .iter()
                    .max_by(|x, y| {
                        let ux = x.rate.unwrap_or(f64::MIN) + s.ucb_c / x.hours.max(1e-9).sqrt();
                        let uy = y.rate.unwrap_or(f64::MIN) + s.ucb_c / y.hours.max(1e-9).sqrt();
                        ux.total_cmp(&uy)
                    })
                    .expect("non-empty");
                (
                    Some(best.offset_bps),
                    if guard { "best_widen_only" } else { "best" },
                )
            }
        };
        Recommendation {
            window,
            live_offset_bps: live,
            recommended_offset_bps: pick,
            reason,
            trips_in_context: ctx.trips,
            unknown_trips: ctx.unknown_trips,
            markout_mean_bps: markout_mean,
            arms,
        }
    }

    /// A `learner` journal row when an hour has passed or the window changed.
    pub fn due_row(&mut self, now: u64, live: Option<f64>, market: &str) -> Option<Value> {
        let w = window_at(now);
        let due = now.saturating_sub(self.state.last_emit_ms) >= EMIT_EVERY_MS
            || self.state.last_window != Some(w);
        if !due {
            return None;
        }
        self.state.last_emit_ms = now;
        self.state.last_window = Some(w);
        let r = self.recommend(now, live);
        Some(json!({
            "kind": "learner",
            "ts_ms": now,
            "market": market,
            "mode": self.mode_str(),
            "window": r.window,
            "live_offset_bps": r.live_offset_bps,
            "recommended_offset_bps": r.recommended_offset_bps,
            "reason": r.reason,
            "trips_in_context": r.trips_in_context,
            "unknown_trips": r.unknown_trips,
            "markout_mean_bps": r.markout_mean_bps,
            "arms": r.arms,
        }))
    }

    fn mode_str(&self) -> &'static str {
        match self.settings.mode {
            LearnerMode::Off => "off",
            LearnerMode::Shadow => "shadow",
            LearnerMode::Live => "live",
        }
    }

    /// The `learner` block of status.json.
    pub fn status(&self, now: u64, live: Option<f64>) -> Value {
        let r = self.recommend(now, live);
        let mut v = json!({
            "mode": self.mode_str(),
            "context": r.window,
            "live_offset": r.live_offset_bps,
            "recommended_offset": r.recommended_offset_bps,
            "reason": r.reason,
            "trips_in_context": r.trips_in_context,
        });
        if self.settings.mode == LearnerMode::Live {
            let choices: BTreeMap<String, Value> = self
                .state
                .live
                .iter()
                .map(|(w, c)| {
                    (
                        format!("{w:?}").to_lowercase(),
                        json!({"offset_bps": c.offset_bps, "decided_ms": c.decided_ms, "reason": c.reason}),
                    )
                })
                .collect();
            let w = window_at(now);
            let next = self
                .state
                .live
                .get(&w)
                .map(|c| c.decided_ms + self.settings.decide_every_ms);
            let scores: Vec<Value> = self
                .recommend_among(w, now, live, &self.settings.live_arms)
                .arms
                .into_iter()
                .map(|a| json!({"offset_bps": a.offset_bps, "hours": a.hours, "rate": a.rate, "eligible": a.eligible}))
                .collect();
            v["live_arms"] = json!(self.settings.live_arms);
            v["live_choices"] = json!(choices);
            v["next_decision_ms"] = json!(next);
            v["live_scores"] = json!(scores);
        }
        v
    }

    /// LIVE: the offset to quote with now. Decides at the first tick of a
    /// window and then at most every `decide_every_ms`; otherwise returns the
    /// standing choice. `fallback` is the configured offset for this tick
    /// (used as the reference arm before any decision). `None` when not live.
    pub fn live_decide(&mut self, now: u64, fallback: Option<f64>) -> Option<LiveDecision> {
        if self.settings.mode != LearnerMode::Live || self.settings.live_arms.is_empty() {
            return None;
        }
        let w = window_at(now);
        let every = self.settings.decide_every_ms;
        // A standing choice no longer among the live arms (operator changed
        // LEARNER_LIVE_ARMS) is dropped: decide now (review P2, pairtrade#406).
        // … and so is one whose arm has since been excluded by a stop breach
        // (#406 P2): it is re-decided at once, not quoted to the interval end.
        let breached = |o: f64| {
            self.state
                .contexts
                .get(&w)
                .and_then(|c| c.breaches.get(&arm_key(o)))
                .is_some_and(|&u| u > now)
        };
        // When EVERY live arm is excluded (e.g. after a daily stop) the
        // re-decision can only land on the widest arm again; keep the standing
        // choice until its interval ends instead of re-deciding (and logging
        // + persisting) on every tick (bot-strategy#1093, AAPL 2026-10-20).
        // A "widest_no_eligible" choice (no live arm eligible, whether by stop
        // exclusion or the widen-only guard) is already the safe fallback:
        // it stands to its interval end even though its own arm is breached,
        // instead of being re-decided to itself on every tick (AAPL
        // 2026-10-20). Any other breached choice (e.g. a tighter arm) is
        // re-decided at once.
        let widest = self
            .settings
            .live_arms
            .iter()
            .copied()
            .fold(f64::NEG_INFINITY, f64::max);
        let current = self.state.live.get(&w).cloned().filter(|c| {
            self.settings
                .live_arms
                .iter()
                .any(|a| (a - c.offset_bps).abs() < 1e-9)
                && (!breached(c.offset_bps)
                    || (c.reason == "widest_no_eligible" && (c.offset_bps - widest).abs() < 1e-9))
        });
        if let Some(c) = &current {
            if now.saturating_sub(c.decided_ms) < every && window_at(c.decided_ms) == w {
                // A restart closed the log with a `None` boundary
                // (`mark_process_start`) while this persisted choice is still
                // quoted: reopen it so fills are attributed to the arm that
                // is actually quoting (review P1, pairtrade#407).
                if self.state.live_log.last().map(|(_, o)| *o) != Some(Some(c.offset_bps)) {
                    self.state.live_log.push((now, Some(c.offset_bps)));
                }
                return Some(LiveDecision {
                    window: w,
                    offset_bps: c.offset_bps,
                    changed: false,
                    reason: "standing",
                    next_decision_ms: c.decided_ms + every,
                });
            }
        }
        let reference = current.as_ref().map(|c| c.offset_bps).or(fallback);
        let arms = self.settings.live_arms.clone();
        let r = self.recommend_among(w, now, reference, &arms);
        let (mut pick, mut reason) = match r.recommended_offset_bps {
            Some(p)
                if r.reason != "no_eligible_arm" && arms.iter().any(|a| (a - p).abs() < 1e-9) =>
            {
                (p, r.reason)
            }
            // No eligible live arm (all excluded): the widest one.
            _ => (*arms.last().expect("non-empty"), "widest_no_eligible"),
        };
        // Hysteresis: an exploiting switch must beat the standing arm clearly.
        if matches!(reason, "best" | "best_widen_only") {
            if let Some(cur) = reference {
                let rate = |o: f64| {
                    r.arms
                        .iter()
                        .find(|a| (a.offset_bps - o).abs() < 1e-9)
                        .filter(|a| a.eligible)
                        .and_then(|a| a.rate)
                };
                if let (Some(rc), Some(rp)) = (rate(cur), rate(pick)) {
                    if (pick - cur).abs() > 1e-9 && rp - rc < self.settings.hysteresis_per_h {
                        pick = cur;
                        reason = "hold_hysteresis";
                    }
                }
            }
        }
        let changed = reference.is_none_or(|c| (c - pick).abs() > 1e-9) || current.is_none();
        self.state.live.insert(
            w,
            LiveChoice {
                offset_bps: pick,
                decided_ms: now,
                reason: reason.to_string(),
            },
        );
        if self.state.live_log.last().map(|(_, o)| *o) != Some(Some(pick)) {
            self.state.live_log.push((now, Some(pick)));
            if self.state.live_log.len() > MAX_LIVE_LOG {
                let drop = self.state.live_log.len() - MAX_LIVE_LOG;
                self.state.live_log.drain(..drop);
            }
        }
        Some(LiveDecision {
            window: w,
            offset_bps: pick,
            changed,
            reason,
            next_decision_ms: now + every,
        })
    }

    /// LIVE: the configured offset is back in force from `now` (learner
    /// error / mode off): fills from here are attributed to the config arm.
    pub fn live_fallback(&mut self, now: u64) {
        if self.state.live_log.last().is_some_and(|(_, o)| o.is_some()) {
            self.state.live_log.push((now, None));
        }
    }

    /// Every process start (any mode, learner off included) closes the
    /// previous process's live arm: from `start_ms` the configured offset is
    /// in force until a new live decision. Returns whether a boundary was
    /// added (the caller persists it).
    pub fn mark_process_start(&mut self, start_ms: u64) -> bool {
        if self.state.live_log.last().is_some_and(|(_, o)| o.is_some()) {
            self.state.live_log.push((start_ms, None));
            true
        } else {
            false
        }
    }

    /// The arm that was quoting up to this tick (the previous tick's), which
    /// a stop detected now is charged to (review P2 round 3, #406).
    pub fn quoting_arm(&self, live: Option<f64>) -> Option<f64> {
        self.state.last_tick_arm.or(live)
    }

    /// LIVE attribution: `Some(Some(arm))` = the learner was quoting `arm` at
    /// `ts_ms`; `Some(None)` = the configured offset was in force; `None` =
    /// before any live decision (use the shadow/history attribution).
    ///
    /// By the row's own timestamp, whatever the current mode: a restart into
    /// shadow still replays earlier live fills under their learned arm
    /// (review P1 round 3, pairtrade#406).
    pub fn live_arm_at(&self, ts_ms: u64) -> Option<Option<f64>> {
        self.state
            .live_log
            .iter()
            .rev()
            .find(|(from, _)| *from <= ts_ms)
            .map(|(_, o)| *o)
    }

    pub fn load(path: &std::path::Path) -> Option<LearnerState> {
        let raw = std::fs::read_to_string(path).ok()?;
        serde_json::from_str(&raw).ok()
    }

    pub fn save(&self, path: &std::path::Path) -> std::io::Result<()> {
        let body = serde_json::to_string(&self.state).map_err(std::io::Error::other)?;
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, body)?;
        std::fs::rename(&tmp, path)
    }

    /// Offline replay of a fills journal (`arcus_vol_runtime learner-replay`):
    /// like `replay`, plus quoting time approximated from the row timestamps
    /// (gaps ≤ 15 min between consecutive rows count as quoting with the
    /// arm `history` says was live). Returns one recommendation per window.
    pub fn replay_offline(&mut self, rows: &[Value], dust: DustRule) -> Vec<Recommendation> {
        let mut last_ts = 0;
        for row in rows {
            let Some(ts) = row.get("ts_ms").and_then(Value::as_u64) else {
                continue;
            };
            let arm = self.settings.history_arm(ts);
            self.on_tick_gap(ts, arm, true, 15 * 60_000);
            self.ingest(row, arm, dust);
            last_ts = last_ts.max(ts);
        }
        [
            Window::Off,
            Window::Pre,
            Window::Cash,
            Window::After,
            Window::Weekend,
        ]
        .into_iter()
        .map(|w| {
            // The arm the history says is live in that window now.
            let live =
                self.settings.history.last().map(
                    |(_, off, sess)| {
                        if w.in_venue_session() {
                            *sess
                        } else {
                            *off
                        }
                    },
                );
            self.recommend_in(w, last_ts, live)
        })
        .collect()
    }

    /// Replay journal rows (bootstrap / offline): in LIVE the persisted
    /// `live_log` says which arm was quoting (review P1, pairtrade#406), else
    /// `history`.
    pub fn replay(&mut self, rows: &[Value], dust: DustRule) {
        for row in rows {
            let arm =
                row.get("ts_ms")
                    .and_then(Value::as_u64)
                    .and_then(|t| match self.live_arm_at(t) {
                        Some(Some(a)) => Some(a),
                        _ => self.settings.history_arm(t),
                    });
            self.ingest(row, arm, dust);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(rfc: &str) -> u64 {
        chrono::DateTime::parse_from_rfc3339(rfc)
            .unwrap()
            .timestamp_millis() as u64
    }

    fn shadow() -> LearnerSettings {
        LearnerSettings {
            mode: LearnerMode::Shadow,
            ..LearnerSettings::off()
        }
    }

    fn fill(seq: u64, ts: u64, inv: &str, notional: &str, realized: &str, role: &str) -> Value {
        json!({"kind": "fill", "seq": seq, "ts_ms": ts, "fill_id": format!("f{seq}"),
               "px": "100", "inventory": inv, "notional": notional,
               "realized": realized, "fee": if role == "maker" { "0" } else { "0.5" },
               "role": role})
    }

    #[test]
    fn windows_follow_new_york_time_and_dst() {
        // Monday 2026-10-05 (EDT, UTC−4).
        assert_eq!(window_at(ms("2026-10-05T03:00:00Z")), Window::Off); // Sun 23:00 ET → weekday overnight
        assert_eq!(window_at(ms("2026-10-05T07:59:00Z")), Window::Off); // 03:59 ET
        assert_eq!(window_at(ms("2026-10-05T08:00:00Z")), Window::Pre); // 04:00 ET
        assert_eq!(window_at(ms("2026-10-05T13:29:00Z")), Window::Pre);
        assert_eq!(window_at(ms("2026-10-05T13:30:00Z")), Window::Cash); // 09:30 ET
        assert_eq!(window_at(ms("2026-10-05T20:00:00Z")), Window::After); // 16:00 ET
        assert_eq!(window_at(ms("2026-10-06T00:00:00Z")), Window::Off); // 20:00 ET
                                                                        // Weekend: Fri 20:00 ET → Sun 20:00 ET.
        assert_eq!(window_at(ms("2026-10-10T00:00:00Z")), Window::Weekend); // Fri 20:00 ET
        assert_eq!(window_at(ms("2026-10-11T23:59:00Z")), Window::Weekend); // Sun 19:59 ET
        assert_eq!(window_at(ms("2026-10-12T00:00:00Z")), Window::Off); // Sun 20:00 ET
                                                                        // After the DST change (EST, UTC−5): cash opens 14:30Z.
        assert_eq!(window_at(ms("2026-11-02T14:29:00Z")), Window::Pre);
        assert_eq!(window_at(ms("2026-11-02T14:30:00Z")), Window::Cash);
    }

    #[test]
    fn a_round_trip_is_attributed_to_the_entry_arm_and_window() {
        let mut l = Learner::new(shadow(), LearnerState::default());
        let t0 = ms("2026-10-05T13:29:45Z"); // pre, 15 s before the cash open
        l.ingest(&fill(1, t0, "25", "2500", "0", "maker"), Some(5.0), 5.0);
        // Closed in the cash window with another arm live: the entry's
        // window and arm count.
        l.ingest(
            &fill(2, t0 + 30_000, "0", "2500", "1.5", "maker"),
            Some(3.0),
            5.0,
        );
        assert!(!l.state.contexts.contains_key(&Window::Cash));
        let ctx = &l.state.contexts[&Window::Pre];
        assert_eq!(ctx.trips, 1);
        let s = &ctx.arms["5"];
        assert_eq!(s.trips, 1.0);
        assert!((s.vol - 5000.0).abs() < 1e-9);
        assert!((s.net - 1.5).abs() < 1e-9);
        assert!(!ctx.arms.contains_key("3"));
        assert!(l.state.open.is_none());
    }

    #[test]
    fn dust_closes_a_trip_and_taker_exits_are_counted() {
        let mut l = Learner::new(shadow(), LearnerState::default());
        let t0 = ms("2026-10-05T03:00:00Z");
        l.ingest(&fill(1, t0, "25", "2500", "0", "maker"), Some(3.0), 5.0);
        // 0.04 × 100 = $4 < $5 dust: trip closed.
        l.ingest(
            &fill(2, t0 + 1_000, "0.04", "2496", "-2", "taker"),
            Some(3.0),
            5.0,
        );
        let s = &l.state.contexts[&Window::Off].arms["3"];
        assert_eq!(s.taker, 1.0);
        assert!((s.net - (-2.5)).abs() < 1e-9);
    }

    #[test]
    fn rows_already_seen_are_skipped() {
        let mut l = Learner::new(shadow(), LearnerState::default());
        let t0 = ms("2026-10-05T03:00:00Z");
        let a = fill(1, t0, "25", "2500", "0", "maker");
        let b = fill(2, t0 + 1_000, "0", "2500", "1", "maker");
        for r in [&a, &b, &a, &b] {
            l.ingest(r, Some(3.0), 5.0);
        }
        assert_eq!(l.state.contexts[&Window::Off].trips, 1);
    }

    #[test]
    fn statistics_decay_with_the_half_life() {
        let mut s = ArmStats {
            trips: 4.0,
            vol: 1000.0,
            net: 2.0,
            taker: 2.0,
            hours: 8.0,
            last_ms: 1,
        };
        s.decay_to(1 + 168 * 3_600_000, 168.0);
        assert!((s.trips - 2.0).abs() < 1e-9 && (s.hours - 4.0).abs() < 1e-9);
    }

    fn with_arm(l: &mut Learner, w: Window, a: f64, hours: f64, net: f64, vol: f64, now: u64) {
        l.state.contexts.entry(w).or_default().arms.insert(
            arm_key(a),
            ArmStats {
                trips: 10.0,
                vol,
                net,
                taker: 0.0,
                hours,
                last_ms: now,
            },
        );
    }

    #[test]
    fn the_policy_picks_the_better_arm_once_all_are_explored() {
        let now = ms("2026-10-05T03:00:00Z");
        let mut l = Learner::new(shadow(), LearnerState::default());
        for a in [2.0, 3.0, 5.0, 8.0, 12.0] {
            with_arm(&mut l, Window::Off, a, 20.0, -2.0, 50_000.0, now);
        }
        with_arm(&mut l, Window::Off, 5.0, 20.0, 10.0, 200_000.0, now);
        let r = l.recommend(now, Some(3.0));
        assert_eq!((r.recommended_offset_bps, r.reason), (Some(5.0), "best"));
    }

    #[test]
    fn an_unexplored_arm_is_recommended_first_nearest_the_live_one() {
        let now = ms("2026-10-05T03:00:00Z");
        let mut l = Learner::new(shadow(), LearnerState::default());
        with_arm(&mut l, Window::Off, 3.0, 50.0, 5.0, 100_000.0, now);
        let r = l.recommend(now, Some(3.0));
        assert_eq!(r.reason, "explore");
        assert_eq!(r.recommended_offset_bps, Some(2.0)); // 0 h, |2−3| = 1 beats 5
                                                         // Floor scales with total hours: 12 bp with 2.5 h < 10% × 100 h / 5 arms.
        for a in [2.0, 3.0, 5.0, 8.0] {
            with_arm(&mut l, Window::Off, a, 25.0, 1.0, 10_000.0, now);
        }
        with_arm(&mut l, Window::Off, 12.0, 1.9, 9.0, 10_000.0, now);
        assert_eq!(
            l.recommend(now, Some(3.0)).recommended_offset_bps,
            Some(12.0)
        );
    }

    #[test]
    fn a_bad_markout_window_only_widens() {
        let now = ms("2026-10-05T03:00:00Z");
        let mut l = Learner::new(shadow(), LearnerState::default());
        for a in [2.0, 3.0, 5.0, 8.0, 12.0] {
            with_arm(&mut l, Window::Off, a, 20.0, 0.0, 10_000.0, now);
        }
        with_arm(&mut l, Window::Off, 2.0, 20.0, 50.0, 500_000.0, now); // best by far
        assert_eq!(
            l.recommend(now, Some(5.0)).recommended_offset_bps,
            Some(2.0)
        );
        let ctx = l.state.contexts.get_mut(&Window::Off).unwrap();
        ctx.markouts = VecDeque::from(vec![-1.5; 20]);
        let r = l.recommend(now, Some(5.0));
        assert!(r.recommended_offset_bps.unwrap() >= 5.0, "{r:?}");
        assert_eq!(r.reason, "best_widen_only");
        assert!(r
            .arms
            .iter()
            .filter(|a| a.offset_bps < 5.0)
            .all(|a| !a.eligible));
    }

    #[test]
    fn markouts_of_entry_fills_feed_the_guard() {
        let mut l = Learner::new(shadow(), LearnerState::default());
        let t0 = ms("2026-10-05T03:00:00Z");
        l.ingest(&fill(1, t0, "25", "2500", "0", "maker"), Some(3.0), 5.0);
        l.ingest(
            &fill(2, t0 + 1_000, "0", "2500", "0", "maker"),
            Some(3.0),
            5.0,
        );
        for (seq, id, h) in [(3, "f1", 60), (4, "f2", 60), (5, "f1", 10)] {
            l.ingest(
                &json!({"kind": "markout", "seq": seq, "fill_id": id, "horizon_s": h, "bps": "-2.0"}),
                None,
                5.0,
            );
        }
        // Only the entry fill's 60 s markout counts.
        assert_eq!(
            l.state.contexts[&Window::Off].markouts,
            VecDeque::from(vec![-2.0])
        );
    }

    #[test]
    fn an_arm_that_breached_the_daily_stop_is_excluded_for_a_while() {
        let now = ms("2026-10-05T03:00:00Z");
        let mut l = Learner::new(shadow(), LearnerState::default());
        for a in [2.0, 3.0, 5.0, 8.0, 12.0] {
            with_arm(&mut l, Window::Off, a, 20.0, 0.0, 10_000.0, now);
        }
        with_arm(&mut l, Window::Off, 2.0, 20.0, 50.0, 500_000.0, now);
        l.note_breach(now, Some(2.0), "2026-10-05");
        let r = l.recommend(now + 1_000, Some(2.0));
        assert_ne!(r.recommended_offset_bps, Some(2.0));
        assert_eq!(
            l.recommend(now + 25 * 3_600_000, Some(2.0))
                .recommended_offset_bps,
            Some(2.0)
        );
    }

    #[test]
    fn quoting_time_accrues_to_the_live_arm_and_ignores_gaps() {
        let mut l = Learner::new(shadow(), LearnerState::default());
        let t0 = ms("2026-10-05T03:00:00Z");
        l.on_tick(t0, Some(3.0), true);
        l.on_tick(t0 + 1_800_000, Some(3.0), true); // 30 min gap: not counted
        for i in 1..=7_200u64 {
            l.on_tick(t0 + 1_800_000 + i * 500, Some(3.0), true);
        }
        l.on_tick(t0 + 1_800_000 + 7_200 * 500 + 500, Some(3.0), false);
        let h = l.state.contexts[&Window::Off].arms["3"].hours;
        // One hour of 500 ms ticks, decayed within the hour (half-life 7 d).
        assert!((h - 1.0).abs() < 5e-3, "{h}");
    }

    #[test]
    fn state_round_trips_through_the_file() {
        let dir = std::env::temp_dir().join(format!("learner-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("learner.json");
        let mut l = Learner::new(shadow(), LearnerState::default());
        let t0 = ms("2026-10-05T13:35:00Z");
        l.ingest(&fill(1, t0, "25", "2500", "0", "maker"), Some(5.0), 5.0);
        l.note_breach(t0, Some(5.0), "2026-10-05");
        l.save(&path).unwrap();
        let back = Learner::load(&path).unwrap();
        assert_eq!(back, l.state);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn bootstrap_attributes_history_and_marks_the_rest_unknown() {
        let mut s = shadow();
        s.history = LearnerSettings::parse_history("2026-10-05T10:19:00Z=2/5").unwrap();
        let mut l = Learner::new(s, LearnerState::default());
        let rows: Vec<Value> = include_str!("offset_learner_testdata/fills.jsonl")
            .lines()
            .filter(|x| !x.trim().is_empty())
            .map(|x| serde_json::from_str(x).unwrap())
            .collect();
        l.replay(&rows, 5.0.into());
        // Before the history: unknown. Off-session trip → 2 bp; cash → 5 bp.
        assert_eq!(l.state.contexts[&Window::Off].unknown_trips, 1);
        assert_eq!(l.state.contexts[&Window::Off].arms["2"].trips, 1.0);
        assert_eq!(l.state.contexts[&Window::Cash].arms["5"].trips, 1.0);
        assert_eq!(l.state.contexts[&Window::Cash].markouts.len(), 1);
        assert_eq!(l.state.seen_seq, Some(9));
    }

    /// The body of `fn name(` in main.rs (to the next method).
    fn main_body(name: &str) -> String {
        let main = include_str!("main.rs");
        let start = main
            .find(&format!("fn {name}("))
            .unwrap_or_else(|| panic!("fn {name} not found"));
        let rest = &main[start..];
        let end = [
            rest[1..].find("\n    async fn "),
            rest[1..].find("\n    fn "),
        ]
        .into_iter()
        .flatten()
        .min()
        .map_or(rest.len(), |i| i + 1);
        rest[..end].to_string()
    }

    #[test]
    fn the_learner_reaches_quoting_only_through_live_offset() {
        let main = include_str!("main.rs");
        // LIVE (bot-strategy#1093): the only write path into quoting is
        // `live_offset`, assigned only in `learner_live_step` (and its
        // `None` initialiser), read only by `presence_now`.
        let writes: Vec<&str> = main
            .lines()
            .filter(|l| l.contains("self.live_offset =") || l.contains("live_offset: "))
            .collect();
        for w in &writes {
            let ok = main_body("learner_live_step").contains(w.trim())
                || w.trim() == "live_offset: None,"
                || w.trim().starts_with("live_offset: Option<");
            assert!(ok, "live_offset written outside learner_live_step: {w}");
        }
        for line in main
            .lines()
            .filter(|l| l.contains("self.live_offset") && !l.contains("self.live_offset ="))
        {
            let ok = ["presence_now", "learner_live_step"]
                .iter()
                .any(|f| main_body(f).contains(line.trim()));
            assert!(ok, "live_offset read outside presence_now: {line}");
        }
        // Its recommendation is never read back into the runtime.
        assert!(!main.contains(".recommend("));
        assert!(!main.contains("recommended_offset_bps\"].as_f64"));
        // The quoting paths never touch the learner.
        // (`tick` only feeds it the markout rows it journals.)
        for f in ["tick", "send_places", "send_modifies"] {
            let body = main_body(f)
                .replace("self.learner_ingest(Some(&row));", "")
                .replace("self.learner_live_step(now);", "");
            assert!(!body.contains("learner"), "fn {f} uses the learner");
        }
        // Only these methods call into it.
        let allowed = [
            "learner_live_offset",
            "learner_live_step",
            "learner_ingest",
            "learner_tick",
            "learner_arm_at",
            "learner_dust_rule",
            "book_at",
            "book_spilled",
            "finish_tick",
        ];
        for line in main.lines().filter(|l| l.contains("self.learner.")) {
            let owner = allowed.iter().any(|f| main_body(f).contains(line.trim()));
            assert!(owner, "learner call outside the shadow hooks: {line}");
        }
        // Fills are credited by their own timestamp with the runtime's dust
        // rule (Codex P2 x2 on pairtrade#391), not the ingestion-time offset.
        let ingest = main_body("learner_ingest");
        assert!(ingest.contains("self.learner_arm_at(ts)"));
        assert!(ingest.contains("self.learner_dust_rule()"));
        assert!(!ingest.contains("learner_live_offset"));
        assert!(main_body("learner_dust_rule").contains("self.venue_min.min_order_qty"));
        // The module holds no config and no quoting handle.
        let me = include_str!("offset_learner.rs");
        let code = &me[..me.find("#[cfg(test)]").unwrap()];
        for banned in ["Config", "presence", "QuotePlan", "dex"] {
            assert!(!code.contains(banned), "offset_learner mentions {banned}");
        }
    }

    #[test]
    fn with_the_gate_off_no_model_is_loaded() {
        // #1120 coexistence: the gate stays off on the live units; off must
        // never read a model file (a missing one would refuse the start).
        let mut cfg = crate::config::tests::test_config();
        cfg.gate.model = Some(std::path::PathBuf::from("/nonexistent/gate-model.json"));
        let gate = crate::build_gate(&cfg).expect("off ignores the model path");
        assert!(!gate.on());
        let body = include_str!("main.rs");
        let b = &body[body.find("fn build_gate(").unwrap()..];
        assert!(
            b.find("if !g.mode.on()").unwrap() < b.find("[GATE] loaded").unwrap(),
            "off returns before any [GATE] log or model load"
        );
    }

    #[test]
    fn offline_replay_gives_one_recommendation_per_window() {
        let mut s = shadow();
        s.history = LearnerSettings::parse_history("2026-10-05T10:19:00Z=2/5").unwrap();
        let mut l = Learner::new(s, LearnerState::default());
        let rows: Vec<Value> = include_str!("offset_learner_testdata/fills.jsonl")
            .lines()
            .filter(|x| !x.trim().is_empty())
            .map(|x| serde_json::from_str(x).unwrap())
            .collect();
        let recs = l.replay_offline(&rows, 5.0.into());
        assert_eq!(recs.len(), 5);
        let cash = recs.iter().find(|r| r.window == Window::Cash).unwrap();
        assert_eq!(cash.live_offset_bps, Some(5.0));
        assert!(cash
            .arms
            .iter()
            .any(|a| a.offset_bps == 5.0 && a.hours > 0.0));
    }

    #[test]
    fn a_restart_never_re_ingests_seq_0() {
        // Codex P1 on pairtrade#391: the journal's first row has seq 0.
        let t0 = ms("2026-10-06T03:00:00Z");
        let rows = vec![
            fill(0, t0, "25", "2500", "0", "maker"),
            fill(1, t0 + 30_000, "0", "2500", "1", "maker"),
            fill(2, t0 + 60_000, "-25", "2500", "0", "maker"),
            fill(3, t0 + 90_000, "0", "2500", "-0.5", "taker"),
        ];
        let mut s = shadow();
        s.history = LearnerSettings::parse_history("2026-10-01T00:00:00Z=2/5").unwrap();
        let mut l = Learner::new(s.clone(), LearnerState::default());
        l.replay(&rows, 5.0.into());
        assert_eq!(l.state.seen_seq, Some(3));
        assert_eq!(l.state.contexts[&Window::Off].trips, 2);
        let dir = std::env::temp_dir().join(format!("learner-seq0-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("learner.json");
        l.save(&path).unwrap();
        // Restart: load, then the same journal is replayed again.
        let mut again = Learner::new(s, Learner::load(&path).unwrap());
        again.replay(&rows, 5.0.into());
        assert_eq!(again.state, l.state);
        assert_eq!(again.state.contexts[&Window::Off].trips, 2);
        assert!(again.state.open.is_none());
        // A fresh state still takes seq 0.
        let mut fresh = Learner::new(shadow(), LearnerState::default());
        fresh.ingest(&rows[0], Some(2.0), 5.0);
        assert!(fresh.state.open.is_some());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn trips_close_on_the_runtimes_venue_minimum_not_the_fallback() {
        // Codex P2 on pairtrade#391: min order 0.001 BTC at $100k = $100,
        // above the $5 fallback. 0.0005 BTC ($50) left over is dust to the
        // runtime, so the trip ends there.
        let rule = DustRule {
            min_qty: Some(0.001),
            dust_usd: 5.0,
            forced_qty: None,
        };
        let t0 = ms("2026-10-06T03:00:00Z");
        let row = |seq: u64, ts: u64, inv: &str| {
            json!({"kind": "fill", "seq": seq, "ts_ms": ts, "fill_id": format!("f{seq}"),
                   "px": "100000", "inventory": inv, "notional": "100",
                   "realized": "0", "fee": "0", "role": "maker"})
        };
        let mut l = Learner::new(shadow(), LearnerState::default());
        l.ingest(&row(1, t0, "0.002"), Some(2.0), rule);
        l.ingest(&row(2, t0 + 1_000, "0.0005"), Some(2.0), rule);
        assert!(l.state.open.is_none(), "closed at the venue minimum");
        let mut fallback = Learner::new(shadow(), LearnerState::default());
        fallback.ingest(&row(1, t0, "0.002"), Some(2.0), 5.0);
        fallback.ingest(&row(2, t0 + 1_000, "0.0005"), Some(2.0), 5.0);
        assert!(
            fallback.state.open.is_some(),
            "the $5 fallback alone keeps it open"
        );
        // Same decision as the runtime's VenueMin::is_dust, case by case.
        use rust_decimal::prelude::FromPrimitive;
        for (min, qty, px) in [
            (Some(0.001), 0.0005, 100_000.0),
            (Some(0.001), 0.001, 100_000.0),
            (None, 0.00004, 100_000.0),
            (None, 0.00006, 100_000.0),
            (Some(0.001), 0.0, 1.0),
        ] {
            let vm = crate::logic::VenueMin {
                min_order_qty: min.and_then(rust_decimal::Decimal::from_f64),
                size_decimals: None,
                dust_usd: rust_decimal::Decimal::from(5),
            };
            let r = DustRule {
                min_qty: min,
                dust_usd: 5.0,
                forced_qty: None,
            };
            let d = |x: f64| rust_decimal::Decimal::from_f64(x).unwrap();
            assert_eq!(
                r.is_dust(qty, px),
                vm.is_dust(d(qty), d(px)),
                "{min:?} {qty} {px}"
            );
        }
        // A quantity the venue refused to flatten is dust too.
        let forced = DustRule {
            forced_qty: Some(0.003),
            ..rule
        };
        assert!(forced.is_dust(0.003, 100_000.0));
    }

    #[test]
    fn a_fill_is_credited_to_the_offset_live_at_its_own_timestamp() {
        // Codex P2 on pairtrade#391: 2 bp off-session, 5 bp in session
        // (09:30-16:00 ET). A fill at 09:29 ET booked after the open counts
        // for the off-session 2 bp, not the 5 bp live at ingestion.
        use rust_decimal::Decimal;
        let mut cfg = crate::config::tests::test_config();
        cfg.quote_offset_bps = Decimal::from(2);
        cfg.repeg_band_bps = Decimal::from(1);
        cfg.session_offset_bps = Some(Decimal::from(5));
        cfg.session_band_bps = Some(Decimal::from(2));
        let session = crate::session::Session {
            hours: Some(crate::session::TradingHours {
                start_s: 9 * 3_600 + 1_800,
                end_s: 16 * 3_600,
                overnight: false,
            }),
            venue_flag: None,
        };
        let started = ms("2026-10-05T13:00:00Z"); // 09:00 ET
        let fill_ts = ms("2026-10-05T13:29:00Z"); // 09:29 ET
        let s = shadow();
        let arm = crate::learner_arm_at(&cfg, &session, &s, started, fill_ts);
        assert_eq!(arm, Some(2.0));
        assert_eq!(
            crate::learner_arm_at(&cfg, &session, &s, started, ms("2026-10-05T13:31:00Z")),
            Some(5.0)
        );
        let mut l = Learner::new(s.clone(), LearnerState::default());
        l.ingest(&fill(1, fill_ts, "25", "2500", "0", "maker"), arm, 5.0);
        l.ingest(
            &fill(2, fill_ts + 30_000, "0", "2500", "1", "maker"),
            arm,
            5.0,
        );
        assert_eq!(l.state.contexts[&Window::Pre].arms["2"].trips, 1.0);
        assert!(!l.state.contexts[&Window::Pre].arms.contains_key("5"));
        // Before this process started, only the history decides; a fill it
        // does not cover is unattributed, never credited to the current
        // config (Codex round 2 on pairtrade#391).
        let mut h = s.clone();
        h.history = LearnerSettings::parse_history("2026-10-01T00:00:00Z=3/8").unwrap();
        let later = ms("2026-10-05T14:00:00Z");
        assert_eq!(
            crate::learner_arm_at(&cfg, &session, &h, later, fill_ts),
            Some(8.0)
        );
        assert_eq!(
            crate::learner_arm_at(&cfg, &session, &s, later, fill_ts),
            None
        );
        let mut late = h.clone();
        late.history = LearnerSettings::parse_history("2026-10-05T13:45:00Z=3/8").unwrap();
        assert_eq!(
            crate::learner_arm_at(&cfg, &session, &late, later, fill_ts),
            None
        );
        let mut u = Learner::new(s.clone(), LearnerState::default());
        let pre_start = crate::learner_arm_at(&cfg, &session, &s, later, fill_ts);
        u.ingest(
            &fill(1, fill_ts, "25", "2500", "0", "maker"),
            pre_start,
            5.0,
        );
        u.ingest(
            &fill(2, fill_ts + 30_000, "0", "2500", "1", "maker"),
            pre_start,
            5.0,
        );
        assert_eq!(u.state.contexts[&Window::Pre].unknown_trips, 1);
        assert!(u.state.contexts[&Window::Pre].arms.is_empty());
    }

    fn live() -> LearnerSettings {
        LearnerSettings {
            mode: LearnerMode::Live,
            ..LearnerSettings::off()
        }
    }

    /// Put decayed-free stats for `arm` into window `w` at `now`.
    fn seed(l: &mut Learner, w: Window, arm: f64, hours: f64, net: f64, now: u64) {
        let s = l
            .state
            .contexts
            .entry(w)
            .or_default()
            .arms
            .entry(arm_key(arm))
            .or_default();
        s.hours = hours;
        s.net = net;
        s.trips = hours;
        s.last_ms = now;
    }

    #[test]
    fn live_picks_only_live_arms_and_explores_untried_ones_first() {
        let now = ms("2026-10-20T15:00:00Z"); // Tue cash
        let mut l = Learner::new(live(), LearnerState::default());
        // 2 and 3 bp look great in shadow history, but are not live arms.
        seed(&mut l, Window::Cash, 2.0, 50.0, 500.0, now);
        seed(&mut l, Window::Cash, 3.0, 50.0, 400.0, now);
        seed(&mut l, Window::Cash, 8.0, 10.0, -5.0, now);
        let d = l.live_decide(now, Some(8.0)).expect("live");
        assert!(d.offset_bps >= LIVE_MIN_OFFSET_BPS, "{d:?}");
        assert!([5.0, 8.0, 12.0].contains(&d.offset_bps), "{d:?}");
        // 5 and 12 are untried: one of them is explored before exploiting 8.
        assert_eq!(d.reason, "explore");
        assert!(d.offset_bps == 5.0 || d.offset_bps == 12.0, "{d:?}");
        assert_eq!(l.live_arm_at(now), Some(Some(d.offset_bps)));
        assert_eq!(l.live_arm_at(now - 1), None, "before the first decision");
    }

    #[test]
    fn live_holds_between_decisions_and_needs_a_clear_win_to_switch() {
        let t0 = ms("2026-10-20T14:00:00Z");
        let mut l = Learner::new(live(), LearnerState::default());
        for a in [5.0, 8.0, 12.0] {
            seed(&mut l, Window::Cash, a, 100.0, 0.0, t0);
        }
        seed(&mut l, Window::Cash, 8.0, 100.0, 100.0, t0); // 8 bp: $1/h
        let d0 = l.live_decide(t0, Some(5.0)).unwrap();
        assert_eq!(d0.offset_bps, 8.0, "{d0:?}");
        // 30 min later 12 bp looks far better, but no decision is due.
        seed(&mut l, Window::Cash, 12.0, 100.0, 10_000.0, t0);
        let d1 = l.live_decide(t0 + 1_800_000, Some(5.0)).unwrap();
        assert_eq!(
            (d1.offset_bps, d1.reason, d1.changed),
            (8.0, "standing", false)
        );
        // After the interval: a marginal edge (< hysteresis) holds 8 bp …
        let t2 = t0 + 3_600_000;
        seed(&mut l, Window::Cash, 12.0, 100.0, 110.0, t2); // +$0.10/h
        seed(&mut l, Window::Cash, 8.0, 100.0, 100.0, t2);
        let d2 = l.live_decide(t2, Some(5.0)).unwrap();
        assert_eq!(
            (d2.offset_bps, d2.reason),
            (8.0, "hold_hysteresis"),
            "{d2:?}"
        );
        // … a clear one switches.
        let t3 = t2 + 3_600_000;
        seed(&mut l, Window::Cash, 12.0, 100.0, 400.0, t3); // +$3/h
        seed(&mut l, Window::Cash, 8.0, 100.0, 100.0, t3);
        let d3 = l.live_decide(t3, Some(5.0)).unwrap();
        assert_eq!((d3.offset_bps, d3.changed), (12.0, true), "{d3:?}");
        assert_eq!(l.live_arm_at(t3 - 1), Some(Some(8.0)));
        assert_eq!(l.live_arm_at(t3), Some(Some(12.0)));
    }

    #[test]
    fn live_respects_the_markout_guard_and_the_stop_exclusion() {
        let t0 = ms("2026-10-20T15:00:00Z");
        let mut l = Learner::new(live(), LearnerState::default());
        for a in [5.0, 8.0, 12.0] {
            seed(&mut l, Window::Cash, a, 100.0, 0.0, t0);
        }
        seed(&mut l, Window::Cash, 5.0, 100.0, 1_000.0, t0); // 5 bp looks best
        l.state.live.insert(
            Window::Cash,
            LiveChoice {
                offset_bps: 8.0,
                decided_ms: t0 - 7_200_000,
                reason: "x".into(),
            },
        );
        // Adverse entry markouts: widen-only from the standing 8 bp.
        let ctx = l.state.contexts.get_mut(&Window::Cash).unwrap();
        ctx.markouts = std::iter::repeat_n(-3.0, 10).collect();
        let d = l.live_decide(t0, Some(8.0)).unwrap();
        assert!(d.offset_bps >= 8.0, "guard must not narrow: {d:?}");
        // Stop exclusion: the arm live at a daily stop is not picked.
        let mut l2 = Learner::new(live(), LearnerState::default());
        for a in [5.0, 8.0, 12.0] {
            seed(&mut l2, Window::Cash, a, 100.0, 0.0, t0);
        }
        seed(&mut l2, Window::Cash, 12.0, 100.0, 1_000.0, t0);
        l2.note_breach(t0, Some(12.0), "2026-10-20");
        let d2 = l2.live_decide(t0, Some(12.0)).unwrap();
        assert_ne!(d2.offset_bps, 12.0, "{d2:?}");
        // All live arms excluded: the widest is used, never something tighter.
        let mut l3 = Learner::new(live(), LearnerState::default());
        for a in [5.0, 8.0, 12.0] {
            l3.state
                .contexts
                .entry(Window::Cash)
                .or_default()
                .breaches
                .insert(arm_key(a), t0 + 1);
        }
        let d3 = l3.live_decide(t0, Some(5.0)).unwrap();
        assert_eq!((d3.offset_bps, d3.reason), (12.0, "widest_no_eligible"));
    }

    #[test]
    fn live_is_off_in_shadow_and_falls_back_cleanly() {
        let now = ms("2026-10-20T15:00:00Z");
        let mut sh = Learner::new(shadow(), LearnerState::default());
        assert!(
            sh.live_decide(now, Some(5.0)).is_none(),
            "shadow never decides"
        );
        assert_eq!(sh.live_arm_at(now), None);
        let mut l = Learner::new(live(), LearnerState::default());
        let d = l.live_decide(now, Some(5.0)).unwrap();
        l.live_fallback(now + 10);
        l.live_fallback(now + 20); // idempotent
        assert_eq!(l.live_arm_at(now + 5), Some(Some(d.offset_bps)));
        assert_eq!(
            l.live_arm_at(now + 15),
            Some(None),
            "config offset in force"
        );
        assert_eq!(l.state.live_log.len(), 2);
        // Empty live arms = no decision (the runtime keeps the config).
        let mut e = Learner::new(
            LearnerSettings {
                live_arms: vec![],
                ..live()
            },
            LearnerState::default(),
        );
        assert!(e.live_decide(now, Some(5.0)).is_none());
    }

    #[test]
    fn live_starts_warm_from_the_shadow_state() {
        let now = ms("2026-10-20T15:00:00Z");
        // A shadow run saved its stats; the same state file loads into live.
        let mut sh = Learner::new(shadow(), LearnerState::default());
        for a in [5.0, 8.0, 12.0] {
            seed(&mut sh, Window::Cash, a, 50.0, 0.0, now);
        }
        seed(&mut sh, Window::Cash, 8.0, 50.0, 200.0, now);
        let raw = serde_json::to_string(&sh.state).unwrap();
        let state: LearnerState = serde_json::from_str(&raw).unwrap();
        let mut l = Learner::new(live(), state);
        let d = l.live_decide(now, Some(5.0)).unwrap();
        assert_eq!((d.offset_bps, d.reason), (8.0, "best"), "{d:?}");
        // An old state file without the live fields still loads.
        let old: LearnerState = serde_json::from_str(
            &raw.replace(",\"live\":{}", "")
                .replace(",\"live_log\":[]", ""),
        )
        .unwrap();
        assert!(old.live.is_empty() && old.live_log.is_empty());
    }

    #[test]
    fn live_replay_attributes_fills_to_the_logged_live_arm() {
        let t0 = ms("2026-10-20T15:00:00Z");
        let mut l = Learner::new(
            LearnerSettings {
                history: LearnerSettings::parse_history("2026-10-01T00:00:00Z=5/8").unwrap(),
                ..live()
            },
            LearnerState::default(),
        );
        l.state.live_log.push((t0, Some(12.0)));
        let rows = vec![
            fill(1, t0 + 1_000, "1", "100", "0", "maker"),
            fill(2, t0 + 2_000, "0", "100", "0.5", "maker"),
        ];
        l.replay(&rows, DustRule::from(1.0));
        let arms = &l.state.contexts[&Window::Cash].arms;
        assert!(arms.contains_key("12"), "{arms:?}");
        assert!(
            !arms.contains_key("8"),
            "not the static history arm: {arms:?}"
        );
    }

    #[test]
    fn a_restart_reopens_the_standing_live_arm_in_the_log() {
        // review P1 (pairtrade#407): restart < decide interval after a live pick.
        let t0 = ms("2026-10-20T15:00:00Z");
        let mut l = Learner::new(live(), LearnerState::default());
        for a in [5.0, 8.0, 12.0] {
            seed(&mut l, Window::Cash, a, 100.0, 0.0, t0);
        }
        seed(&mut l, Window::Cash, 12.0, 100.0, 1_000.0, t0);
        let d = l.live_decide(t0, Some(5.0)).expect("live");
        let arm = d.offset_bps;
        assert!(l.mark_process_start(t0 + 60_000));
        assert_eq!(l.live_arm_at(t0 + 61_000), Some(None));
        let d2 = l.live_decide(t0 + 120_000, Some(5.0)).expect("live");
        assert_eq!(d2.reason, "standing");
        assert_eq!(d2.offset_bps, arm);
        assert_eq!(l.live_arm_at(t0 + 121_000), Some(Some(arm)));
        // idempotent: a second standing tick does not append again
        let n = l.state.live_log.len();
        l.live_decide(t0 + 180_000, Some(5.0));
        assert_eq!(l.state.live_log.len(), n);
    }

    #[test]
    fn all_arms_breached_does_not_redecide_every_tick() {
        let t0 = ms("2026-10-20T15:00:00Z");
        let mut l = Learner::new(live(), LearnerState::default());
        for a in [5.0, 8.0, 12.0] {
            seed(&mut l, Window::Cash, a, 100.0, 0.0, t0);
        }
        seed(&mut l, Window::Cash, 5.0, 100.0, 1_000.0, t0);
        let d0 = l.live_decide(t0, Some(8.0)).unwrap();
        assert_eq!(d0.offset_bps, 5.0, "{d0:?}");
        // every live arm excluded in this window (breaches persist for
        // breach_hours, so several days' stops can cover all of them)
        for a in [5.0, 8.0, 12.0] {
            l.state
                .contexts
                .entry(Window::Cash)
                .or_default()
                .breaches
                .insert(arm_key(a), t0 + 86_400_000);
        }
        // a tighter excluded choice is moved to the widest at once …
        let d1 = l.live_decide(t0 + 2_000, Some(8.0)).unwrap();
        assert_eq!(d1.offset_bps, 12.0, "{d1:?} (was {d0:?})");
        // … and the widest then stands: no new decision, no log growth
        let n = l.state.live_log.len();
        for k in 1..10u64 {
            let d = l.live_decide(t0 + 2_000 + k * 500, Some(8.0)).unwrap();
            assert_eq!(d.reason, "standing", "tick {k}: {d:?}");
            assert_eq!(d.offset_bps, 12.0);
            assert!(!d.changed);
        }
        assert_eq!(l.state.live_log.len(), n);
    }

    #[test]
    fn widest_no_eligible_stands_when_only_the_widest_is_breached() {
        // AAPL 2026-10-20: 12 bp breached; 5/8 not breached but no arm eligible.
        let t0 = ms("2026-10-20T15:00:00Z");
        let mut l = Learner::new(live(), LearnerState::default());
        l.state.live.insert(
            Window::Cash,
            LiveChoice {
                offset_bps: 12.0,
                decided_ms: t0,
                reason: "widest_no_eligible".into(),
            },
        );
        l.state
            .contexts
            .entry(Window::Cash)
            .or_default()
            .breaches
            .insert(arm_key(12.0), t0 + 86_400_000);
        let n = l.state.live_log.len();
        for k in 1..10u64 {
            let d = l.live_decide(t0 + k * 500, Some(8.0)).unwrap();
            assert_eq!(d.reason, "standing", "tick {k}: {d:?}");
            assert_eq!(d.offset_bps, 12.0);
        }
        assert!(l.state.live_log.len() <= n + 1);
    }

    #[test]
    fn a_standing_choice_removed_from_the_live_arms_is_redecided() {
        let t0 = ms("2026-10-20T15:00:00Z");
        let mut l = Learner::new(
            LearnerSettings {
                live_arms: vec![8.0, 12.0],
                ..live()
            },
            LearnerState::default(),
        );
        l.state.live.insert(
            Window::Cash,
            LiveChoice {
                offset_bps: 5.0,
                decided_ms: t0 - 60_000,
                reason: "x".into(),
            },
        );
        let d = l.live_decide(t0, Some(8.0)).unwrap();
        assert_ne!(d.reason, "standing");
        assert!(d.offset_bps >= 8.0, "{d:?}");
    }

    #[test]
    fn quoting_time_goes_to_the_arm_that_was_quoting() {
        let t0 = ms("2026-10-20T15:00:00Z");
        let mut l = Learner::new(live(), LearnerState::default());
        l.on_tick(t0, Some(8.0), true);
        // A decision switches to 12 bp; the 30 s since the last tick were
        // quoted at 8 bp.
        l.on_tick(t0 + 30_000, Some(12.0), true);
        let arms = &l.state.contexts[&Window::Cash].arms;
        assert!((arms["8"].hours - 30.0 / 3600.0).abs() < 1e-9, "{arms:?}");
        assert!(
            !arms.contains_key("12") || arms["12"].hours == 0.0,
            "{arms:?}"
        );
        l.on_tick(t0 + 60_000, Some(12.0), true);
        assert!((l.state.contexts[&Window::Cash].arms["12"].hours - 30.0 / 3600.0).abs() < 1e-9);
    }

    #[test]
    fn a_breached_standing_arm_is_redecided_at_once() {
        let t0 = ms("2026-10-20T15:00:00Z");
        let mut l = Learner::new(live(), LearnerState::default());
        for a in [5.0, 8.0, 12.0] {
            seed(&mut l, Window::Cash, a, 100.0, 0.0, t0);
        }
        seed(&mut l, Window::Cash, 8.0, 100.0, 1_000.0, t0);
        let d0 = l.live_decide(t0, Some(5.0)).unwrap();
        assert_eq!(d0.offset_bps, 8.0);
        l.note_breach(t0 + 60_000, Some(8.0), "2026-10-20");
        let d1 = l.live_decide(t0 + 120_000, Some(8.0)).unwrap();
        assert_ne!(d1.reason, "standing");
        assert_ne!(d1.offset_bps, 8.0, "{d1:?}");
    }

    #[test]
    fn mode_changes_keep_attribution_by_timestamp() {
        let t0 = ms("2026-10-20T15:00:00Z");
        let h = LearnerSettings::parse_history("2026-10-01T00:00:00Z=5/8").unwrap();
        let hour = 3_600_000;
        // live → shadow: a live process quoted 12 bp from t0; a shadow
        // process starts at t0 + 1 h and replays the live rows.
        let mut lv = Learner::new(
            LearnerSettings {
                history: h.clone(),
                ..live()
            },
            LearnerState::default(),
        );
        lv.state.live_log.push((t0, Some(12.0)));
        let raw = serde_json::to_string(&lv.state).unwrap();
        let mut sh = Learner::new(
            LearnerSettings {
                history: h.clone(),
                ..shadow()
            },
            serde_json::from_str(&raw).unwrap(),
        );
        assert!(sh.mark_process_start(t0 + hour));
        sh.replay(
            &[
                fill(1, t0 + 60_000, "1", "100", "0", "maker"),
                fill(2, t0 + 120_000, "0", "100", "0", "maker"),
            ],
            DustRule::from(1.0),
        );
        assert!(
            sh.state.contexts[&Window::Cash].arms.contains_key("12"),
            "live rows keep 12 bp in shadow"
        );
        // Rows after the shadow start are the configured arm, not 12.
        assert_eq!(sh.live_arm_at(t0 + hour + 1), Some(None));
        // live → off → live: the off process (t0+1h) closes 12 bp; the next
        // live process (t0+3h) replays the off-period rows as configured.
        let mut l2 = Learner::new(
            LearnerSettings {
                history: h.clone(),
                ..live()
            },
            serde_json::from_str(&raw).unwrap(),
        );
        assert!(l2.mark_process_start(t0 + hour)); // the off process
        assert!(!l2.mark_process_start(t0 + 3 * hour)); // already closed
        l2.replay(
            &[
                fill(1, t0 + 2 * hour, "1", "100", "0", "maker"),
                fill(2, t0 + 2 * hour + 60_000, "0", "100", "0", "maker"),
            ],
            DustRule::from(1.0),
        );
        let arms = &l2.state.contexts[&Window::Cash].arms;
        assert!(
            arms.contains_key("8") && !arms.contains_key("12"),
            "off-period rows: config arm, {arms:?}"
        );
    }

    #[test]
    fn a_stop_is_charged_to_the_arm_that_was_quoting() {
        let t0 = ms("2026-10-20T15:00:00Z");
        let mut l = Learner::new(live(), LearnerState::default());
        l.on_tick(t0, Some(8.0), true);
        // A decision switched to 12 bp on the tick the stop is detected.
        let arm = l.quoting_arm(Some(12.0));
        assert_eq!(arm, Some(8.0));
        l.note_breach(t0 + 1_000, arm, "2026-10-20");
        let b = &l.state.contexts[&Window::Cash].breaches;
        assert!(b.contains_key("8") && !b.contains_key("12"), "{b:?}");
    }

    #[test]
    fn history_parses_and_rejects_garbage() {
        let h =
            LearnerSettings::parse_history("2026-10-09T17:08:00Z=3/5, 2026-10-05T10:19:00Z=2/5")
                .unwrap();
        assert_eq!(h[0].1, 2.0); // sorted
        assert!(LearnerSettings::parse_history("2026-10-05=2").is_err());
        assert_eq!(LearnerMode::parse("live").unwrap(), LearnerMode::Live);
        assert!(LearnerMode::parse("enforce").is_err());
    }
}
