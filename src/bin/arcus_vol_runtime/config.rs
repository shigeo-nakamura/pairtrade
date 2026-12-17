//! Env configuration (prefix `ARCUS_VOL_`). Defaults are the parameters
//! frozen on bot-strategy#1093; loosening one needs an owner decision
//! recorded there.

use crate::quote_gate::{feed, FallbackPolicy, GateMode};
use anyhow::{bail, Context, Result};
use rust_decimal::Decimal;
use std::path::PathBuf;
use std::str::FromStr;

/// `ARCUS_VOL_LIVE_CONFIRM` must equal this for any live order.
pub const LIVE_CONFIRM_TOKEN: &str = "1093-G2";
/// `ARCUS_VOL_GATE_ENFORCE_CONFIRM` must equal this for `GATE_MODE=enforce`
/// (bot-strategy#1120 design §6.3): shadow readout PASS, then the owner
/// sets it. Shadow needs no token.
pub const GATE_ENFORCE_CONFIRM_TOKEN: &str = "1120-arcus";

/// Smallest re-peg band with an offset. The venue rounds a resting price
/// away from the touch by up to one tick, so a band narrower than the tick
/// (in bp of price) would see every placed quote as off target and requote
/// it each tick. 1 bp is far above the BTC tick (~0.012 bp); on a market
/// whose tick is 1 bp of price or more the band must be set above the tick.
pub const MIN_REPEG_BAND_BPS: Decimal = Decimal::ONE;

#[derive(Debug, Clone)]
pub struct Config {
    pub market: String,
    pub clip_usd: Decimal,
    pub skew_usd: Decimal,
    pub hard_cap_usd: Decimal,
    pub margin_usd: Decimal,
    pub leverage: u32,
    /// Quotes are sized so a fill keeps |inventory| ≤ effective cap × this
    /// (see `effective_cap`): with the frozen params the effective cap equals
    /// one clip, and a quote sized to land exactly on the cap would trip the
    /// cap flatten on every fill.
    pub cap_headroom: Decimal,
    pub max_hold_secs: u64,
    pub daily_stop_usd: Decimal,
    pub cum_stop_usd: Decimal,
    pub tick_ms: u64,
    pub shock_bps: Decimal,
    pub shock_window_secs: u64,
    pub cooldown_secs: u64,
    pub book_stale_secs: u64,
    pub dms_secs: u64,
    pub dms_refresh_secs: u64,
    /// Request timeout of one arm/refresh call (bot-strategy#1093): a stalled
    /// venue call must not hold the refresh past the deadline.
    pub dms_call_timeout_secs: u64,
    /// Log an ERROR once per UTC day when this market's suspected switch
    /// fires reach this count (0 = off). Arcus caps fires at 10 per UTC day
    /// per subaccount, shared by the markets of the wallet.
    pub dms_fire_alert: u32,
    pub reconcile_secs: u64,
    pub position_poll_secs: u64,
    pub taker_fee_bps: Decimal,
    pub maker_fee_bps: Decimal,
    pub qty_decimals: u32,
    pub min_quote_usd: Decimal,
    /// Inventory below this notional is DUST while the venue minimum is not
    /// yet known from the ticker (bot-strategy#1093 dust fix): it cannot be
    /// flattened or quoted out, so it is carried as if flat. Arcus's
    /// documented order floor is $5.
    pub dust_usd: Decimal,
    pub flatten_slippage_bps: u32,
    /// How long a live fill with no reported fee waits before it is booked
    /// at the taker fee (`fee_estimated`).
    pub fee_wait_secs: u64,
    /// Presence quoting (bot-strategy#1093 option B): rest quotes this many
    /// bp behind the touch (0 = at the touch, the default). At an offset a
    /// quote fills only when a sweep reaches it, so volume is near zero;
    /// the point is to test whether resting quotes alone earn MM points.
    pub quote_offset_bps: Decimal,
    /// With an offset, keep a resting quote while its distance from the
    /// touch stays within offset ± this many bp; re-peg only outside.
    /// Must be >= 1 (`MIN_REPEG_BAND_BPS`) and < the offset. Ignored at
    /// offset 0.
    pub repeg_band_bps: Decimal,
    /// Session offset (bot-strategy#1093): while the market's venue session
    /// is open (US equity/ETF perps: 04:00–20:00 New York) quotes rest this
    /// far behind the touch instead of `quote_offset_bps`, with this band.
    /// Both unset = one offset at all times (the old behaviour). Requires
    /// presence mode outside the session too (`quote_offset_bps` > 0), so
    /// the quoting mode itself never flips at a boundary.
    pub session_offset_bps: Option<Decimal>,
    pub session_band_bps: Option<Decimal>,
    /// Per-position stop (bot-strategy#1093): flatten (taker) once the open
    /// position's adverse move against its average entry reaches this many
    /// bp at a fresh mark, then pull quotes for `POSITION_STOP_COOLDOWN_SECS`.
    /// Unset = off. 1..=500.
    pub position_stop_bps: Option<Decimal>,
    /// Quote gate (bot-strategy#1120, `quote_gate`): `ARCUS_VOL_GATE_*`.
    /// `off` (default) leaves the tick exactly as before; `shadow` computes
    /// and logs, never acts; `enforce` needs `GATE_ENFORCE_CONFIRM`.
    pub gate: GateSettings,
    /// Offset learner (bot-strategy#1093, `offset_learner`):
    /// `ARCUS_VOL_LEARNER*`. `off` (default), `shadow` (records what it
    /// would choose) or `live` (sets the offset within `LIVE_ARMS`).
    pub learner: crate::offset_learner::LearnerSettings,
    /// Shadow toxicity feature log (bot-strategy#1093, `toxicity`):
    /// `ARCUS_VOL_TOXICITY_*`. Off by default; on = log only, never acts.
    pub toxicity: crate::toxicity::Settings,
    pub state_dir: PathBuf,
    pub dry_run: bool,
    pub live_confirm: String,
    /// `ARCUS_ACCOUNT_INDEX` (the connector's own env): live refuses 0.
    pub account_index: Option<u8>,
    pub ws_url: String,
    /// `ARCUS_REST_ENDPOINT` (the connector's own env): the market-row read
    /// that tells the session.
    pub rest_url: String,
    /// `ARCUS_ADDRESS` (the connector's own env), for the account lock.
    pub arcus_address: Option<String>,
    /// Account-lock namespace, independent of STATE_DIR.
    pub lock_dir: PathBuf,
}

/// One offset/band pair: offset in 0..=100; with an offset the band must be
/// at least `MIN_REPEG_BAND_BPS` (a zero or sub-tick band re-pegs on every
/// tick: no "consistent" quote, only cancel/place churn) and smaller than
/// the offset (a quote that is kept can never sit at or through the touch).
fn validate_offset_pair(
    off_name: &str,
    band_name: &str,
    offset: Decimal,
    band: Decimal,
) -> Result<()> {
    if offset < Decimal::ZERO || offset > Decimal::ONE_HUNDRED {
        bail!("ARCUS_VOL_{off_name} must be in 0..=100 (got {offset})");
    }
    if band < Decimal::ZERO {
        bail!("ARCUS_VOL_{band_name} must be >= 0 (got {band})");
    }
    if offset > Decimal::ZERO && (band < MIN_REPEG_BAND_BPS || band >= offset) {
        bail!(
            "with ARCUS_VOL_{off_name}={offset} ARCUS_VOL_{band_name} must be >= {MIN_REPEG_BAND_BPS} and < the offset (got {band})"
        );
    }
    Ok(())
}

/// An optional decimal env value: unset or blank = `None`.
fn opt_dec(name: &str) -> Result<Option<Decimal>> {
    match var(name) {
        None => Ok(None),
        Some(raw) => raw
            .trim()
            .parse::<Decimal>()
            .map(Some)
            .with_context(|| format!("{name}={raw} is not a decimal")),
    }
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

fn dec(name: &str, default: &str) -> Result<Decimal> {
    let raw = var(name).unwrap_or_else(|| default.to_string());
    Decimal::from_str(raw.trim()).with_context(|| format!("{name}={raw} is not a decimal"))
}

fn int<T: FromStr>(name: &str, default: T) -> Result<T> {
    match var(name) {
        None => Ok(default),
        Some(raw) => raw
            .trim()
            .parse()
            .map_err(|_| anyhow::anyhow!("{name}={raw} is not an integer")),
    }
}

/// Strict boolean: only true/false/1/0/yes/no (trimmed, any case); unset
/// means `default`. Anything else is a startup error, so a typo in
/// `ARCUS_VOL_DRY_RUN` can never select live (Codex P1, pairtrade#361).
pub fn parse_bool(name: &str, raw: Option<&str>, default: bool) -> Result<bool> {
    let Some(raw) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(default);
    };
    match raw.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        _ => bail!("{name}={raw} is not a boolean (use true/false/1/0/yes/no)"),
    }
}

/// `ARCUS_VOL_LEARNER*` (bot-strategy#1093 offset learner).
pub(crate) fn learner_from_env() -> Result<crate::offset_learner::LearnerSettings> {
    use crate::offset_learner::{LearnerMode, LearnerSettings};
    let mut s = LearnerSettings::off();
    if let Some(raw) = var("ARCUS_VOL_LEARNER") {
        s.mode = LearnerMode::parse(&raw).map_err(|e| anyhow::anyhow!("ARCUS_VOL_LEARNER: {e}"))?;
    }
    if let Some(raw) = var("ARCUS_VOL_LEARNER_ARMS") {
        let mut arms = Vec::new();
        for a in raw.split(',').map(str::trim).filter(|a| !a.is_empty()) {
            let v: f64 = a
                .parse()
                .map_err(|_| anyhow::anyhow!("ARCUS_VOL_LEARNER_ARMS: {a} is not a number"))?;
            if !(1.0..=100.0).contains(&v) {
                bail!("ARCUS_VOL_LEARNER_ARMS: {v} is outside 1..=100 bp");
            }
            arms.push(v);
        }
        if arms.is_empty() {
            bail!("ARCUS_VOL_LEARNER_ARMS is empty");
        }
        arms.sort_by(f64::total_cmp);
        arms.dedup();
        s.arms = arms;
    }
    let f = |k: &str, d: f64| -> Result<f64> {
        match var(k) {
            None => Ok(d),
            Some(raw) => raw
                .trim()
                .parse::<f64>()
                .map_err(|_| anyhow::anyhow!("{k}={raw} is not a number")),
        }
    };
    s.half_life_h = f("ARCUS_VOL_LEARNER_HALF_LIFE_H", s.half_life_h)?;
    s.point_value_per_m = f("ARCUS_VOL_LEARN_POINT_VALUE_PER_M", s.point_value_per_m)?;
    if !s.half_life_h.is_finite()
        || s.half_life_h <= 0.0
        || !s.point_value_per_m.is_finite()
        || s.point_value_per_m < 0.0
    {
        bail!(
            "ARCUS_VOL_LEARNER_HALF_LIFE_H must be > 0 and ARCUS_VOL_LEARN_POINT_VALUE_PER_M >= 0"
        );
    }
    if let Some(raw) = var("ARCUS_VOL_LEARNER_HISTORY") {
        s.history = LearnerSettings::parse_history(&raw)
            .map_err(|e| anyhow::anyhow!("ARCUS_VOL_LEARNER_HISTORY: {e}"))?;
    }
    if let Some(raw) = var("ARCUS_VOL_LEARNER_LIVE_ARMS") {
        let mut arms = Vec::new();
        for a in raw.split(',').map(str::trim).filter(|a| !a.is_empty()) {
            let v: f64 = a
                .parse()
                .map_err(|_| anyhow::anyhow!("ARCUS_VOL_LEARNER_LIVE_ARMS: {a} is not a number"))?;
            arms.push(v);
        }
        arms.sort_by(f64::total_cmp);
        arms.dedup();
        s.live_arms = arms;
    }
    let minutes = f("ARCUS_VOL_LEARNER_DECIDE_MINUTES", 60.0)?;
    if !(5.0..=24.0 * 60.0).contains(&minutes) {
        bail!("ARCUS_VOL_LEARNER_DECIDE_MINUTES={minutes} is outside 5..=1440");
    }
    s.decide_every_ms = (minutes * 60_000.0) as u64;
    s.hysteresis_per_h = f("ARCUS_VOL_LEARNER_HYSTERESIS_PER_H", s.hysteresis_per_h)?;
    if !s.hysteresis_per_h.is_finite() || s.hysteresis_per_h < 0.0 {
        bail!("ARCUS_VOL_LEARNER_HYSTERESIS_PER_H must be >= 0");
    }
    if s.mode == LearnerMode::Live {
        // The point value decides how much bleed the learner buys volume
        // with: LIVE refuses the shadow default and needs it stated.
        if var("ARCUS_VOL_LEARN_POINT_VALUE_PER_M").is_none() {
            bail!("ARCUS_VOL_LEARNER=live needs ARCUS_VOL_LEARN_POINT_VALUE_PER_M (config LEARNER_POINT_VALUE_PER_M, $ per $1M volume)");
        }
        validate_live_arms(&s)?;
    }
    Ok(s)
}

/// LIVE arms: non-empty, each ≥ `LIVE_MIN_OFFSET_BPS` and one of `arms`.
pub(crate) fn validate_live_arms(s: &crate::offset_learner::LearnerSettings) -> Result<()> {
    use crate::offset_learner::LIVE_MIN_OFFSET_BPS;
    if s.live_arms.is_empty() {
        bail!("ARCUS_VOL_LEARNER_LIVE_ARMS is empty");
    }
    for &a in &s.live_arms {
        if !a.is_finite() || a < LIVE_MIN_OFFSET_BPS {
            bail!("ARCUS_VOL_LEARNER_LIVE_ARMS: {a} bp is below the live floor {LIVE_MIN_OFFSET_BPS} bp");
        }
        if !s.arms.iter().any(|x| (x - a).abs() < 1e-9) {
            bail!(
                "ARCUS_VOL_LEARNER_LIVE_ARMS: {a} is not one of ARCUS_VOL_LEARNER_ARMS {:?}",
                s.arms
            );
        }
    }
    Ok(())
}

/// `ARCUS_VOL_TOXICITY_*` (bot-strategy#1093 shadow toxicity log):
/// `LOG` on|off (default off); `REF` = Lighter Core symbol of the reference
/// book (default: the market without `-USD`; `none` = no reference);
/// `LIGHTER_URL` = REST base (default mainnet).
pub fn toxicity_from_env(market: &str) -> Result<crate::toxicity::Settings> {
    use crate::toxicity::{default_ref_symbol, Settings, LIGHTER_MAINNET};
    let on = match var("ARCUS_VOL_TOXICITY_LOG").as_deref().map(str::trim) {
        None | Some("off") | Some("") => false,
        Some("on") => true,
        Some(other) => bail!("ARCUS_VOL_TOXICITY_LOG={other} is not on|off"),
    };
    let ref_symbol = match var("ARCUS_VOL_TOXICITY_REF").as_deref().map(str::trim) {
        None | Some("") => Some(default_ref_symbol(market)),
        Some("none") => None,
        Some(s) => Some(s.to_ascii_uppercase()),
    };
    let lighter_base = var("ARCUS_VOL_TOXICITY_LIGHTER_URL")
        .unwrap_or_else(|| LIGHTER_MAINNET.to_string())
        .trim_end_matches('/')
        .to_string();
    Ok(Settings {
        on,
        ref_symbol,
        lighter_base,
    })
}

/// `ARCUS_VOL_GATE_*` (bot-strategy#1120 design §6.3).
#[derive(Debug, Clone, PartialEq)]
pub struct GateSettings {
    pub mode: GateMode,
    /// Model file (design §5.2). Required for `enforce`; optional for
    /// `shadow` (a market with no model records `model_missing` on every
    /// cycle, e.g. SPY-USD, which has no Binance reference).
    pub model: Option<PathBuf>,
    pub fallback: FallbackPolicy,
    pub ref_stale_ms: u64,
    pub event_cooldown_s: u64,
    pub warmup_s: u64,
    /// `all` (default; the shadow week needs every feature) or `none`.
    pub log_features: bool,
    pub enforce_confirm: String,
    /// Reference WS endpoints (tests / future sidecar); not launcher keys.
    pub binance_ws_base: String,
    pub hyperliquid_ws: String,
}

impl GateSettings {
    fn from_env() -> Result<Self> {
        let p = |k: &str| format!("ARCUS_VOL_GATE_{k}");
        let mode = match var(&p("MODE")) {
            None => GateMode::Off,
            Some(raw) => {
                GateMode::parse(&raw).map_err(|e| anyhow::anyhow!("{}: {e}", p("MODE")))?
            }
        };
        let fallback = match var(&p("FALLBACK")) {
            None => FallbackPolicy::Baseline,
            Some(raw) => FallbackPolicy::parse(&raw)
                .map_err(|e| anyhow::anyhow!("{}: {e}", p("FALLBACK")))?,
        };
        let log_features = match var(&p("LOG_FEATURES")).as_deref().map(str::trim) {
            None | Some("all") => true,
            Some("none") => false,
            Some(other) => bail!("{}={other} is not all|none", p("LOG_FEATURES")),
        };
        Ok(GateSettings {
            mode,
            model: var(&p("MODEL")).map(PathBuf::from),
            fallback,
            ref_stale_ms: int(&p("REF_STALE_MS"), 10_000u64)?,
            event_cooldown_s: int(&p("EVENT_COOLDOWN_S"), 60u64)?,
            warmup_s: int(&p("WARMUP_S"), 900u64)?,
            log_features,
            enforce_confirm: var(&p("ENFORCE_CONFIRM")).unwrap_or_default(),
            binance_ws_base: var(&p("BINANCE_WS_BASE"))
                .unwrap_or_else(|| feed::BINANCE_WS_BASE.to_string()),
            hyperliquid_ws: var(&p("HYPERLIQUID_WS"))
                .unwrap_or_else(|| feed::HYPERLIQUID_WS.to_string()),
        })
    }

    #[cfg(test)]
    pub fn off() -> Self {
        GateSettings {
            mode: GateMode::Off,
            model: None,
            fallback: FallbackPolicy::Baseline,
            ref_stale_ms: 10_000,
            event_cooldown_s: 60,
            warmup_s: 900,
            log_features: true,
            enforce_confirm: String::new(),
            binance_ws_base: feed::BINANCE_WS_BASE.to_string(),
            hyperliquid_ws: feed::HYPERLIQUID_WS.to_string(),
        }
    }

    pub fn config(&self) -> crate::quote_gate::GateConfig {
        crate::quote_gate::GateConfig {
            mode: self.mode,
            fallback: self.fallback,
            ref_stale_ms: self.ref_stale_ms,
            event_cooldown_ms: self.event_cooldown_s * 1_000,
            warmup_ms: self.warmup_s * 1_000,
            log_features: self.log_features,
        }
    }
}

/// Enforce is never the default and never silent: it needs the exact
/// confirm token AND a model file. Shadow and off need nothing.
pub fn gate_enforce_gate(
    mode: GateMode,
    confirm: &str,
    model: Option<&PathBuf>,
) -> Result<(), String> {
    if mode != GateMode::Enforce {
        return Ok(());
    }
    if confirm != GATE_ENFORCE_CONFIRM_TOKEN {
        return Err(format!(
            "ARCUS_VOL_GATE_MODE=enforce needs ARCUS_VOL_GATE_ENFORCE_CONFIRM={GATE_ENFORCE_CONFIRM_TOKEN} (shadow readout PASS first, design §10)"
        ));
    }
    if model.is_none() {
        return Err("ARCUS_VOL_GATE_MODE=enforce needs ARCUS_VOL_GATE_MODEL".into());
    }
    Ok(())
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let p = |k: &str| format!("ARCUS_VOL_{k}");
        let market = var(&p("MARKET")).unwrap_or_else(|| "BTC-USD".to_string());
        let cfg = Config {
            toxicity: toxicity_from_env(&market)?,
            market,
            clip_usd: dec(&p("CLIP_USD"), "10000")?,
            skew_usd: dec(&p("SKEW_USD"), "10000")?,
            hard_cap_usd: dec(&p("HARD_CAP_USD"), "30000")?,
            margin_usd: dec(&p("MARGIN_USD"), "2000")?,
            leverage: int(&p("LEVERAGE"), 5u32)?,
            cap_headroom: dec(&p("CAP_HEADROOM"), "0.95")?,
            max_hold_secs: int(&p("MAX_HOLD_SECS"), 300u64)?,
            daily_stop_usd: dec(&p("DAILY_STOP_USD"), "50")?,
            cum_stop_usd: dec(&p("CUM_STOP_USD"), "250")?,
            tick_ms: int(&p("TICK_MS"), 500u64)?,
            shock_bps: dec(&p("SHOCK_BPS"), "5")?,
            shock_window_secs: int(&p("SHOCK_WINDOW_SECS"), 2u64)?,
            cooldown_secs: int(&p("COOLDOWN_SECS"), 10u64)?,
            book_stale_secs: int(&p("BOOK_STALE_SECS"), 5u64)?,
            dms_secs: int(&p("DMS_SECS"), 30u64)?,
            dms_refresh_secs: int(&p("DMS_REFRESH_SECS"), 10u64)?,
            dms_call_timeout_secs: int(&p("DMS_CALL_TIMEOUT_SECS"), 4u64)?,
            dms_fire_alert: int(&p("DMS_FIRE_ALERT"), 3u32)?,
            reconcile_secs: int(&p("RECONCILE_SECS"), 15u64)?,
            position_poll_secs: int(&p("POSITION_POLL_SECS"), 5u64)?,
            taker_fee_bps: dec(&p("TAKER_FEE_BPS"), "2.25")?,
            maker_fee_bps: dec(&p("MAKER_FEE_BPS"), "0")?,
            qty_decimals: int(&p("QTY_DECIMALS"), 5u32)?,
            min_quote_usd: dec(&p("MIN_QUOTE_USD"), "50")?,
            dust_usd: dec(&p("DUST_USD"), "5")?,
            flatten_slippage_bps: int(&p("FLATTEN_SLIPPAGE_BPS"), 20u32)?,
            fee_wait_secs: int(&p("FEE_WAIT_SECS"), 30u64)?,
            quote_offset_bps: dec(&p("QUOTE_OFFSET_BPS"), "0")?,
            repeg_band_bps: dec(&p("REPEG_BAND_BPS"), "0")?,
            session_offset_bps: opt_dec(&p("SESSION_OFFSET_BPS"))?,
            session_band_bps: opt_dec(&p("SESSION_BAND_BPS"))?,
            position_stop_bps: opt_dec(&p("POSITION_STOP_BPS"))?,
            gate: GateSettings::from_env()?,
            learner: learner_from_env()?,
            state_dir: PathBuf::from(
                var(&p("STATE_DIR")).unwrap_or_else(|| "/opt/debot/arcus_vol".to_string()),
            ),
            dry_run: parse_bool(
                &p("DRY_RUN"),
                std::env::var(p("DRY_RUN")).ok().as_deref(),
                true,
            )?,
            live_confirm: var(&p("LIVE_CONFIRM")).unwrap_or_default(),
            account_index: match var("ARCUS_ACCOUNT_INDEX") {
                None => None,
                Some(raw) => Some(
                    raw.trim()
                        .parse()
                        .with_context(|| format!("ARCUS_ACCOUNT_INDEX={raw}"))?,
                ),
            },
            rest_url: var("ARCUS_REST_ENDPOINT")
                .unwrap_or_else(|| "https://api.arcus.xyz".to_string())
                .trim_end_matches('/')
                .to_string(),
            ws_url: var("ARCUS_WEBSOCKET_ENDPOINT")
                .unwrap_or_else(|| "wss://api.arcus.xyz/v1/ws".to_string()),
            arcus_address: var("ARCUS_ADDRESS"),
            lock_dir: PathBuf::from(var(&p("LOCK_DIR")).unwrap_or_else(|| {
                format!(
                    "{}/.local/state/arcus_vol/locks",
                    var("HOME").unwrap_or_else(|| "/tmp".to_string())
                )
            })),
        };
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> Result<()> {
        self.validate_learner_arms()?;
        let positive = [
            ("CLIP_USD", self.clip_usd),
            ("SKEW_USD", self.skew_usd),
            ("HARD_CAP_USD", self.hard_cap_usd),
            ("MARGIN_USD", self.margin_usd),
            ("DAILY_STOP_USD", self.daily_stop_usd),
            ("DUST_USD", self.dust_usd),
            ("CUM_STOP_USD", self.cum_stop_usd),
            ("SHOCK_BPS", self.shock_bps),
        ];
        for (name, v) in positive {
            if v <= Decimal::ZERO {
                bail!("ARCUS_VOL_{name} must be > 0 (got {v})");
            }
        }
        if self.leverage == 0 || self.tick_ms == 0 {
            bail!("ARCUS_VOL_LEVERAGE and ARCUS_VOL_TICK_MS must be > 0");
        }
        if self.cap_headroom <= Decimal::ZERO || self.cap_headroom > Decimal::ONE {
            bail!("ARCUS_VOL_CAP_HEADROOM must be in (0, 1]");
        }
        if self.dms_secs < 5 || self.dms_secs > 300 || self.dms_refresh_secs >= self.dms_secs {
            bail!("ARCUS_VOL_DMS_SECS must be 5..=300 and above DMS_REFRESH_SECS");
        }
        if self.dms_call_timeout_secs == 0
            || self.dms_call_timeout_secs + self.dms_refresh_secs >= self.dms_secs
        {
            bail!(
                "ARCUS_VOL_DMS_CALL_TIMEOUT_SECS must be >= 1 and DMS_REFRESH_SECS + it below DMS_SECS"
            );
        }
        if let Some(stop) = self.position_stop_bps {
            if stop < Decimal::ONE || stop > Decimal::from(500) {
                bail!("ARCUS_VOL_POSITION_STOP_BPS must be 1..=500 (got {stop})");
            }
        }
        gate_enforce_gate(
            self.gate.mode,
            &self.gate.enforce_confirm,
            self.gate.model.as_ref(),
        )
        .map_err(|e| anyhow::anyhow!(e))?;
        if self.gate.mode.on() {
            if self.gate.ref_stale_ms < 1_000 || self.gate.ref_stale_ms > 120_000 {
                bail!("ARCUS_VOL_GATE_REF_STALE_MS must be 1000..=120000");
            }
            if self.gate.warmup_s > 7_200 || self.gate.event_cooldown_s > 3_600 {
                bail!("ARCUS_VOL_GATE_WARMUP_S must be <= 7200 and ARCUS_VOL_GATE_EVENT_COOLDOWN_S <= 3600");
            }
        }
        self.validate_presence()
    }

    /// Presence-quoting parameters: the base pair, and the session pair when
    /// configured (see `validate_offset_pair`).
    fn validate_presence(&self) -> Result<()> {
        validate_offset_pair(
            "QUOTE_OFFSET_BPS",
            "REPEG_BAND_BPS",
            self.quote_offset_bps,
            self.repeg_band_bps,
        )?;
        match (self.session_offset_bps, self.session_band_bps) {
            (None, None) => Ok(()),
            (Some(offset), Some(band)) => {
                if self.quote_offset_bps <= Decimal::ZERO {
                    bail!("ARCUS_VOL_SESSION_OFFSET_BPS needs presence quoting off-session too (ARCUS_VOL_QUOTE_OFFSET_BPS > 0)");
                }
                if offset <= Decimal::ZERO {
                    bail!("ARCUS_VOL_SESSION_OFFSET_BPS must be > 0 (got {offset})");
                }
                validate_offset_pair("SESSION_OFFSET_BPS", "SESSION_BAND_BPS", offset, band)
            }
            _ => bail!(
                "set both ARCUS_VOL_SESSION_OFFSET_BPS and ARCUS_VOL_SESSION_BAND_BPS, or neither"
            ),
        }
    }

    /// The cap actually enforced: the frozen hard cap, or what the allocated
    /// margin supports at the configured leverage, whichever is smaller.
    pub fn effective_cap_usd(&self) -> Decimal {
        self.hard_cap_usd
            .min(self.margin_usd * Decimal::from(self.leverage))
    }

    /// The cap quotes are sized against (see `cap_headroom`).
    pub fn quote_cap_usd(&self) -> Decimal {
        self.effective_cap_usd() * self.cap_headroom
    }

    pub fn presence(&self) -> crate::logic::Presence {
        crate::logic::Presence {
            offset_bps: self.quote_offset_bps,
            band_bps: self.repeg_band_bps,
        }
    }

    /// Whether a session offset is configured (only then is the session
    /// read at all).
    /// Offset learner (bot-strategy#1093): every live offset in use must be
    /// one of its arms, or its quoting time and trips would belong to no
    /// arm (an at-touch 0 bp offset with the learner on is invalid).
    fn validate_learner_arms(&self) -> Result<()> {
        if self.learner.mode == crate::offset_learner::LearnerMode::Off {
            return Ok(());
        }
        let live = [
            ("ARCUS_VOL_QUOTE_OFFSET_BPS", Some(self.quote_offset_bps)),
            ("ARCUS_VOL_SESSION_OFFSET_BPS", self.session_offset_bps),
        ];
        for (name, v) in live {
            let Some(v) = v else { continue };
            let bp = rust_decimal::prelude::ToPrimitive::to_f64(&v).unwrap_or(f64::NAN);
            if !self.learner.arms.iter().any(|a| (a - bp).abs() < 1e-9) {
                bail!(
                    "{name}={v} is not one of ARCUS_VOL_LEARNER_ARMS {:?}: with ARCUS_VOL_LEARNER=shadow every live offset must be an arm",
                    self.learner.arms
                );
            }
        }
        if self.learner.mode == crate::offset_learner::LearnerMode::Live {
            // LIVE substitutes only the offset; the configured band stays, so
            // every live arm must exceed every band it can be paired with
            // (the `0 < band < offset` invariant; Codex P1, pairtrade#406).
            let bands = [Some(self.repeg_band_bps), self.session_band_bps];
            for band in bands.into_iter().flatten() {
                let b = rust_decimal::prelude::ToPrimitive::to_f64(&band).unwrap_or(f64::NAN);
                for &a in &self.learner.live_arms {
                    if a.is_nan() || b.is_nan() || a <= b {
                        bail!("ARCUS_VOL_LEARNER_LIVE_ARMS: {a} bp is not above the repeg band {band} bp (band < offset)");
                    }
                }
            }
        }
        Ok(())
    }

    pub fn session_switching(&self) -> bool {
        self.session_offset_bps.is_some() && self.session_band_bps.is_some()
    }

    /// The presence parameters in force: the session pair while the venue
    /// session is open (`Some(true)`), the base pair otherwise — off-hours,
    /// no session (crypto) or not known yet.
    pub fn presence_for(&self, in_session: Option<bool>) -> crate::logic::Presence {
        match (in_session, self.session_offset_bps, self.session_band_bps) {
            (Some(true), Some(offset_bps), Some(band_bps)) => crate::logic::Presence {
                offset_bps,
                band_bps,
            },
            _ => self.presence(),
        }
    }

    pub fn mode(&self) -> &'static str {
        if self.dry_run {
            "dry_run"
        } else {
            "live"
        }
    }
}

/// Live needs all three: DRY_RUN off, the confirm token, and a dedicated
/// non-zero subaccount (subaccount 0 holds the owner's manual trading).
/// Exact value of `ARCUS_VOL_ALLOW_ACCOUNT0` that lets live run on subaccount
/// 0, which is shared with the owner's manual trading (owner decision
/// 2026-10-01, bot-strategy#1093).
pub const ALLOW_ACCOUNT0_TOKEN: &str = "I-understand-shared-account";

pub fn live_gate(
    dry_run: bool,
    confirm: &str,
    account_index: Option<u8>,
    allow_account0: &str,
) -> Result<(), String> {
    if dry_run {
        return Ok(());
    }
    if confirm != LIVE_CONFIRM_TOKEN {
        return Err(format!(
            "ARCUS_VOL_DRY_RUN=false needs ARCUS_VOL_LIVE_CONFIRM={LIVE_CONFIRM_TOKEN}"
        ));
    }
    match account_index {
        // Arcus subaccounts are 0..=9; 0 holds the owner's manual trading.
        Some(i) if (1..=9).contains(&i) => Ok(()),
        Some(0) if allow_account0 == ALLOW_ACCOUNT0_TOKEN => Ok(()),
        other => Err(format!(
            "live needs a dedicated Arcus subaccount: ARCUS_ACCOUNT_INDEX must be in 1..=9 (got {}); \
             subaccount 0 is shared with manual trading and needs ARCUS_VOL_ALLOW_ACCOUNT0={ALLOW_ACCOUNT0_TOKEN}",
            other.map_or_else(|| "unset".to_string(), |i| i.to_string())
        )),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn live_gate_needs_token_and_nonzero_subaccount() {
        assert!(live_gate(true, "", None, "").is_ok());
        assert!(live_gate(false, "", Some(1), "").is_err());
        assert!(live_gate(false, "1093", Some(1), "").is_err());
        assert!(live_gate(false, LIVE_CONFIRM_TOKEN, None, "").is_err());
        assert!(live_gate(false, LIVE_CONFIRM_TOKEN, Some(0), "").is_err());
        assert!(live_gate(false, LIVE_CONFIRM_TOKEN, Some(3), "").is_ok());
        assert!(live_gate(false, LIVE_CONFIRM_TOKEN, Some(1), "").is_ok());
        // Subaccount 0 (shared with manual trading) only with the exact opt-in.
        assert!(live_gate(false, LIVE_CONFIRM_TOKEN, Some(0), "yes").is_err());
        assert!(live_gate(
            false,
            LIVE_CONFIRM_TOKEN,
            Some(0),
            "i-understand-shared-account"
        )
        .is_err());
        assert!(live_gate(false, LIVE_CONFIRM_TOKEN, Some(0), ALLOW_ACCOUNT0_TOKEN).is_ok());
        assert!(live_gate(false, "", Some(0), ALLOW_ACCOUNT0_TOKEN).is_err());
        assert!(live_gate(false, LIVE_CONFIRM_TOKEN, Some(10), ALLOW_ACCOUNT0_TOKEN).is_err());
        assert!(live_gate(false, LIVE_CONFIRM_TOKEN, Some(255), ALLOW_ACCOUNT0_TOKEN).is_err());
        let refused = live_gate(false, LIVE_CONFIRM_TOKEN, Some(0), "").unwrap_err();
        assert!(refused.contains("ARCUS_VOL_ALLOW_ACCOUNT0"), "{refused}");
        assert!(live_gate(false, LIVE_CONFIRM_TOKEN, Some(9), "").is_ok());
        for bad in [10u8, 42, 255] {
            let err = live_gate(false, LIVE_CONFIRM_TOKEN, Some(bad), "").unwrap_err();
            assert!(err.contains("1..=9"), "{err}");
        }
    }

    #[test]
    fn dry_run_parses_strictly_and_a_typo_is_an_error_not_live() {
        let n = "ARCUS_VOL_DRY_RUN";
        assert!(parse_bool(n, None, true).unwrap());
        assert!(parse_bool(n, Some("  "), true).unwrap());
        for t in ["true", "TRUE", " 1 ", "yes", "Yes"] {
            assert!(parse_bool(n, Some(t), false).unwrap(), "{t}");
        }
        for f in ["false", "False", "0", "no", " NO "] {
            assert!(!parse_bool(n, Some(f), true).unwrap(), "{f}");
        }
        for typo in ["flase", "treu", "off", "on", "2", "y", "n"] {
            assert!(parse_bool(n, Some(typo), true).is_err(), "{typo}");
        }
    }

    #[test]
    fn presence_params_are_validated() {
        let d = |s: &str| Decimal::from_str(s).unwrap();
        // Defaults (offset 0): at the touch, any non-negative band is ignored.
        let mut cfg = test_config();
        assert!(cfg.validate().is_ok());
        assert!(!cfg.presence().on());
        cfg.repeg_band_bps = d("3");
        assert!(cfg.validate().is_ok());
        // Offset 5 with band 2 is fine.
        cfg.quote_offset_bps = d("5");
        cfg.repeg_band_bps = d("2");
        assert!(cfg.validate().is_ok());
        assert!(cfg.presence().on());
        // Band 0 with an offset is refused (review #4): it would re-peg on
        // every tick of the touch. So is any band under 1 bp (review 3 #3):
        // narrower than the venue's rounding it would churn the same way.
        for bad in ["0", "0.01", "0.99"] {
            cfg.repeg_band_bps = d(bad);
            let err = cfg.validate().unwrap_err().to_string();
            assert!(err.contains("REPEG_BAND_BPS"), "band {bad}: {err}");
        }
        cfg.repeg_band_bps = d("1");
        assert!(cfg.validate().is_ok());
        // Band == offset or above is refused (a kept quote could reach the
        // touch); so is a negative band.
        for bad in ["5", "7", "-1"] {
            cfg.repeg_band_bps = d(bad);
            assert!(cfg.validate().is_err(), "band {bad}");
        }
        cfg.repeg_band_bps = d("2");
        // Offset range 0..=100.
        cfg.quote_offset_bps = d("100");
        assert!(cfg.validate().is_ok());
        cfg.quote_offset_bps = d("100.5");
        assert!(cfg.validate().is_err());
        cfg.quote_offset_bps = d("-0.1");
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn the_session_pair_is_validated_and_used_only_in_session() {
        let d = |s: &str| Decimal::from_str(s).unwrap();
        let mut cfg = test_config();
        cfg.quote_offset_bps = d("2");
        cfg.repeg_band_bps = d("1");
        // Unset: one pair at all times, no session read.
        assert!(cfg.validate().is_ok());
        assert!(!cfg.session_switching());
        assert_eq!(cfg.presence_for(Some(true)), cfg.presence());
        // Both set: the session pair while in session only.
        cfg.session_offset_bps = Some(d("5"));
        cfg.session_band_bps = Some(d("2"));
        assert!(cfg.validate().is_ok());
        assert!(cfg.session_switching());
        let on = cfg.presence_for(Some(true));
        assert_eq!((on.offset_bps, on.band_bps), (d("5"), d("2")));
        for s in [Some(false), None] {
            let p = cfg.presence_for(s);
            assert_eq!((p.offset_bps, p.band_bps), (d("2"), d("1")), "{s:?}");
        }
        // The same rules as the base pair: band >= 1 and < offset, 0..=100.
        for (off, band) in [
            ("5", "0.5"),
            ("5", "5"),
            ("5", "-1"),
            ("100.5", "2"),
            ("0", "0"),
        ] {
            cfg.session_offset_bps = Some(d(off));
            cfg.session_band_bps = Some(d(band));
            let err = cfg.validate().unwrap_err().to_string();
            assert!(err.contains("SESSION_"), "{off}/{band}: {err}");
        }
        // Half a pair is refused.
        cfg.session_offset_bps = Some(d("5"));
        cfg.session_band_bps = None;
        assert!(cfg.validate().unwrap_err().to_string().contains("both"));
        // Off-session must be presence mode too (the mode never flips).
        cfg.session_band_bps = Some(d("2"));
        cfg.quote_offset_bps = Decimal::ZERO;
        cfg.repeg_band_bps = Decimal::ZERO;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("QUOTE_OFFSET_BPS > 0"), "{err}");
    }

    #[test]
    fn position_stop_is_optional_and_bounded() {
        let mut cfg = test_config();
        assert!(cfg.validate().is_ok());
        for ok in ["1", "25", "500"] {
            cfg.position_stop_bps = Some(Decimal::from_str(ok).unwrap());
            assert!(cfg.validate().is_ok(), "{ok}");
        }
        for bad in ["0", "0.5", "-25", "500.01"] {
            cfg.position_stop_bps = Some(Decimal::from_str(bad).unwrap());
            assert!(cfg.validate().is_err(), "{bad}");
        }
    }

    #[test]
    fn gate_enforce_needs_the_token_and_a_model_shadow_needs_nothing() {
        let model = PathBuf::from("/etc/debot-arcus-vol/gate/arcus-BTC-USD.json");
        assert!(gate_enforce_gate(GateMode::Off, "", None).is_ok());
        assert!(gate_enforce_gate(GateMode::Shadow, "", None).is_ok());
        assert!(gate_enforce_gate(GateMode::Shadow, "", Some(&model)).is_ok());
        let err = gate_enforce_gate(GateMode::Enforce, "", Some(&model)).unwrap_err();
        assert!(err.contains("GATE_ENFORCE_CONFIRM"), "{err}");
        assert!(gate_enforce_gate(GateMode::Enforce, "1120", Some(&model)).is_err());
        assert!(gate_enforce_gate(GateMode::Enforce, "1120-ARCUS", Some(&model)).is_err());
        let err =
            gate_enforce_gate(GateMode::Enforce, GATE_ENFORCE_CONFIRM_TOKEN, None).unwrap_err();
        assert!(err.contains("GATE_MODEL"), "{err}");
        assert!(
            gate_enforce_gate(GateMode::Enforce, GATE_ENFORCE_CONFIRM_TOKEN, Some(&model)).is_ok()
        );
        // Through validate(): the default config is off and valid; enforce
        // without the token is refused at startup.
        let mut cfg = test_config();
        assert_eq!(cfg.gate.mode, GateMode::Off);
        assert!(cfg.validate().is_ok());
        cfg.gate.mode = GateMode::Enforce;
        cfg.gate.model = Some(model.clone());
        assert!(cfg.validate().is_err());
        cfg.gate.enforce_confirm = GATE_ENFORCE_CONFIRM_TOKEN.to_string();
        assert!(cfg.validate().is_ok());
        cfg.gate.mode = GateMode::Shadow;
        cfg.gate.enforce_confirm.clear();
        cfg.gate.model = None;
        assert!(cfg.validate().is_ok());
        cfg.gate.ref_stale_ms = 500;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn the_learner_needs_every_live_offset_to_be_an_arm() {
        use crate::offset_learner::LearnerMode;
        let mut cfg = test_config();
        cfg.quote_offset_bps = Decimal::ZERO; // at the touch
        cfg.session_offset_bps = None;
        assert!(cfg.validate_learner_arms().is_ok(), "learner off: no check");
        cfg.learner.mode = LearnerMode::Shadow;
        let e = cfg.validate_learner_arms().unwrap_err().to_string();
        assert!(e.contains("ARCUS_VOL_QUOTE_OFFSET_BPS=0"), "{e}");
        cfg.quote_offset_bps = Decimal::from(2);
        assert!(cfg.validate_learner_arms().is_ok());
        cfg.session_offset_bps = Some(Decimal::from(4));
        let e = cfg.validate_learner_arms().unwrap_err().to_string();
        assert!(e.contains("ARCUS_VOL_SESSION_OFFSET_BPS=4"), "{e}");
        cfg.session_offset_bps = Some(Decimal::from(5));
        assert!(cfg.validate_learner_arms().is_ok());
        cfg.quote_offset_bps = Decimal::from_str("2.5").unwrap();
        assert!(cfg.validate_learner_arms().is_err());
        // The full validation runs it too: a config valid with the learner
        // off is refused with it on, for this reason.
        let mut full = test_config();
        full.validate().expect("the base test config is valid");
        full.learner.mode = LearnerMode::Shadow;
        full.learner.arms = vec![7.0];
        let e = full.validate().unwrap_err().to_string();
        assert!(e.contains("is not one of ARCUS_VOL_LEARNER_ARMS"), "{e}");
    }

    #[test]
    fn live_arms_must_exceed_every_configured_band() {
        use crate::offset_learner::LearnerMode;
        let mut cfg = test_config();
        cfg.quote_offset_bps = Decimal::from(5);
        cfg.repeg_band_bps = Decimal::from(1);
        cfg.session_offset_bps = Some(Decimal::from(8));
        cfg.session_band_bps = Some(Decimal::from(2));
        cfg.learner.mode = LearnerMode::Live;
        assert!(cfg.validate_learner_arms().is_ok(), "5/8/12 vs bands 1/2");
        cfg.session_offset_bps = Some(Decimal::from(12));
        cfg.session_band_bps = Some(Decimal::from(7));
        let e = cfg.validate_learner_arms().unwrap_err().to_string();
        assert!(e.contains("not above the repeg band 7"), "{e}");
    }

    #[test]
    fn live_arms_are_bounded_and_must_be_arms() {
        use crate::offset_learner::{LearnerMode, LearnerSettings};
        let mut s = LearnerSettings {
            mode: LearnerMode::Live,
            ..LearnerSettings::off()
        };
        assert!(super::validate_live_arms(&s).is_ok(), "default 5/8/12");
        s.live_arms = vec![3.0, 5.0, 8.0];
        assert!(
            super::validate_live_arms(&s).is_ok(),
            "3 bp is the live floor (owner 2026-11-04)"
        );
        s.live_arms = vec![2.0, 5.0];
        let e = super::validate_live_arms(&s).unwrap_err().to_string();
        assert!(e.contains("below the live floor"), "{e}");
        s.live_arms = vec![5.0, 7.0];
        let e = super::validate_live_arms(&s).unwrap_err().to_string();
        assert!(e.contains("is not one of ARCUS_VOL_LEARNER_ARMS"), "{e}");
        s.live_arms = vec![];
        assert!(super::validate_live_arms(&s).is_err());
    }

    #[test]
    fn effective_cap_is_the_smaller_of_hard_cap_and_margin_times_leverage() {
        let mut cfg = test_config();
        assert_eq!(cfg.effective_cap_usd(), Decimal::from(10_000));
        assert_eq!(cfg.quote_cap_usd(), Decimal::from(9_500));
        cfg.margin_usd = Decimal::from(10_000);
        assert_eq!(cfg.effective_cap_usd(), Decimal::from(30_000));
    }

    pub(crate) fn test_config() -> Config {
        Config {
            market: "BTC-USD".to_string(),
            clip_usd: Decimal::from(10_000),
            skew_usd: Decimal::from(10_000),
            hard_cap_usd: Decimal::from(30_000),
            margin_usd: Decimal::from(2_000),
            leverage: 5,
            cap_headroom: Decimal::from_str("0.95").unwrap(),
            max_hold_secs: 300,
            daily_stop_usd: Decimal::from(50),
            cum_stop_usd: Decimal::from(250),
            tick_ms: 500,
            shock_bps: Decimal::from(5),
            shock_window_secs: 2,
            cooldown_secs: 10,
            book_stale_secs: 5,
            dms_secs: 30,
            dms_refresh_secs: 10,
            dms_call_timeout_secs: 4,
            dms_fire_alert: 3,
            reconcile_secs: 15,
            position_poll_secs: 5,
            taker_fee_bps: Decimal::from_str("2.25").unwrap(),
            maker_fee_bps: Decimal::ZERO,
            qty_decimals: 5,
            min_quote_usd: Decimal::from(50),
            dust_usd: Decimal::from(5),
            flatten_slippage_bps: 20,
            fee_wait_secs: 30,
            quote_offset_bps: Decimal::ZERO,
            repeg_band_bps: Decimal::ZERO,
            session_offset_bps: None,
            session_band_bps: None,
            position_stop_bps: None,
            gate: GateSettings::off(),
            learner: crate::offset_learner::LearnerSettings::off(),
            toxicity: crate::toxicity::Settings::default(),
            state_dir: PathBuf::from("/tmp/unused"),
            dry_run: true,
            live_confirm: String::new(),
            account_index: None,
            ws_url: String::new(),
            rest_url: String::new(),
            arcus_address: None,
            lock_dir: PathBuf::from("/tmp/unused"),
        }
    }
}
