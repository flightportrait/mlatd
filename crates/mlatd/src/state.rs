//! Per-shard server state. Each shard owns one State and processes its
//! messages in one task; there are no locks. Results leave through a
//! channel to the output task.

use crate::clocksync::PairModel;
use crate::solve::{self, Observation};
use crate::stats::{Counters, Funnel};
use crate::track::TrackFilter;
use mb_core::{Ecef, Geodetic, Icao, C_MPS};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

pub struct ReceiverInfo {
    pub user: String,
    /// Process-wide serial, mlat-server's `uid`: what aircraft.json's
    /// tracking_receivers lists.
    pub uid: u64,
    pub uuid: Option<String>,
    pub privacy: bool,
    /// mlat-server's connection_info string, for clients.json.
    pub connection_info: String,
    pub source_ip: String,
    pub source_port: u16,
    pub geo: Geodetic,
    pub ecef: Ecef,
    pub freq_hz: f64,
    pub gps: bool,
    /// Expected timing error fed to the weighted solve, seconds (1σ).
    /// Covers clock jitter plus pair-model slack; per clock type.
    pub jitter_s: f64,
    /// When the connection last read anything from its feeder (scaled
    /// output clock, f64 bits), heartbeats included. Written by the
    /// connection, read when another connection claims the same user.
    pub last_read: Arc<AtomicU64>,
}

/// A connection that has read from its feeder this recently is live; a
/// same-user connection without a telling uuid is refused rather than let
/// in over it. mlat-client sends a heartbeat every 120 s when it has
/// nothing else to say (jsonclient.py, heartbeat_interval); one missed,
/// plus slack. mlat-server itself closes a connection quiet for 150 s.
/// 0.4.8 took the heartbeat for 30 s and judged a quiet, live feeder dead
/// after 65 s: a same-name twin reconnecting then replaced it.
const CONNECTION_LIVE_S: f64 = 150.0;

/// A receiver slot plus the generation it was issued with. Slot indexes
/// are reused across reconnects; the generation tells stale holders apart.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct RxRef {
    pub idx: usize,
    pub gen: u32,
}

/// Per-aircraft publication state. Ports of mlat-server's tail-control
/// heuristics (mlattrack.py): warm starts, solve backoff, and an
/// accuracy-scaled output rate.
#[derive(Clone, Copy, Default)]
struct Track {
    last_pos: Option<Geodetic>,
    last_time_scaled: f64,
    last_attempt_scaled: f64,
    /// Last attempt at a track-gated 4-receiver solve (four_rx_consistent).
    /// Kept apart from `last_attempt_scaled` so a refused 4-receiver fix
    /// does not hold back the next frame, which more receivers may have
    /// heard.
    last_gated_attempt_scaled: f64,
    /// Last attempt at a three-receiver solve, kept apart for the same
    /// reason: most are refused, and one must never cost the aircraft a
    /// frame more receivers heard (sharing the gated stamp took 8 % of the
    /// valley scenario's fixes, every one a 4-receiver solve).
    last_three_attempt_scaled: f64,
    /// Last accepted fix from four receivers or more. A three-receiver
    /// solve is not attempted within THREE_RX_QUIET_S of one: it fills
    /// gaps, it does not compete with better fixes for the output rate.
    last_full_time_scaled: f64,
    /// Consecutive speed-gate rejections. A long run means the track itself
    /// is wrong (locked onto an early bad fix); the gate then resets the
    /// track instead of suppressing a correct stream.
    speed_rejects: u32,
}

struct SyncPoint {
    created: Instant,
    /// (receiver idx, corrected even transmit time, corrected odd transmit time)
    reporters: Vec<(usize, f64, f64)>,
}

struct Group {
    created: Instant,
    icao: Icao,
    df17: bool,
    /// (receiver idx, arrival time in that receiver's clock s, output clock
    /// at insertion). The insertion stamp is stored because one content key
    /// can hold several distinct transmissions; see solve_group.
    entries: Vec<(usize, f64, f64)>,
    /// For an ADS-B frame multilaterated for self-truth: the position this
    /// very frame carries, which is what its fix is scored against.
    claimed: Option<Geodetic>,
}

/// Learned per-receiver systematic timing bias (not an mlat-server port).
/// Wrong reported coordinates, cable/processing delay, and altitude error
/// all appear as a stable signed solve residual for that receiver. A slow
/// EMA over well-observed solves learns the bias; the solver subtracts it.
#[derive(Clone, Copy, Default)]
struct RxBias {
    bias_s: f64,
    /// EMA of |residual − bias| — the receiver's non-correctable scatter.
    /// Above QUARANTINE_MAD_S the receiver is excluded from solves (but its
    /// bias keeps training, so a recovered sensor re-admits itself). An
    /// adaptive replacement for mlat-server's manual blacklist. Measured on
    /// LocaRDS: sensor os-495 appeared in ghost fixes at 13 %, the other
    /// sensors at ~0.5 %.
    mad_s: f64,
    n: u32,
    /// How large this receiver's squared solve residuals run against its
    /// stated timing error, less 1 (so a new receiver starts at "as
    /// stated"): a slow average over every solve it is in, each residual
    /// scaled up for the share the fit absorbed. It scales the published
    /// error estimate (Solution::err_report_m), never the solve weights.
    excess_var: f64,
}

const QUARANTINE_MAD_S: f64 = 1.5e-6;
const QUARANTINE_MIN_N: u32 = 30;

/// An aircraft not heard for this long leaves every per-aircraft map:
/// the export entry, its track, altitude, own-position reference and
/// smoothing filter. Nothing reads older state (warm start 60 s, dof rule
/// 30 s, INTEREST_S 60 s), and mlat-server's aircraft.json lists live
/// aircraft only. At 3600 s a busy network held 16,000+ aircraft per
/// status tick; the solver-side maps had no expiry at all and grew for
/// the life of the process.
const AC_EXPIRE_S: f64 = 300.0;
/// How often a shard's sweep runs the expiry pass (real seconds).
const EXPIRE_EVERY_S: f64 = 10.0;
/// A receiver counts as hearing / syncing on an aircraft for this long
/// after its last message from it.
const INTEREST_S: f64 = 60.0;
/// A group member farther than this from the fix did not hear that
/// aircraft: the radio horizon from FL450 to a 300 m mast is ~555 km
/// (4/3-earth). Groups key on the raw message, so a short frame (DF4,
/// DF11) that two aircraft happen to share inside the window joins
/// receivers on both; each cluster solves on its own and its fix goes
/// only to the members in range of it.
const RESULT_RANGE_M: f64 = 600_000.0;

/// Per-receiver export bookkeeping (clients.json): what it sent since
/// the last export and which aircraft it is contributing to.
#[derive(Default)]
struct RxLog {
    /// Messages since the last export (mlat-server: message_counter).
    msgs: u64,
    /// icao → last scaled time this receiver reported a sync pair on it.
    sync: HashMap<Icao, f64>,
    /// icao → last scaled time this receiver reported an mlat frame on it.
    mlat: HashMap<Icao, f64>,
    /// Fudged map position (None under privacy), mlat-server's mapLat/Lon.
    map_pos: Option<(f64, f64)>,
}

/// Per-aircraft export bookkeeping (aircraft.json).
#[derive(Default)]
struct AcLog {
    seen: f64,
    /// Sync observations accepted / gate-rejected, decayed 0.8 per export
    /// like mlat-server's sync_good / sync_bad.
    sync_good: f64,
    sync_bad: f64,
    mlat_msgs: u64,
    results: u64,
    /// Published fixes, oldest first: those within FIT_WINDOW_S of the
    /// newest, and never fewer than the last two (heading and speed). The
    /// 4-receiver gate fits the aircraft's motion to them.
    fixes: VecDeque<Fix>,
    /// Fixes published with a track velocity (aircraft.json's
    /// mlat_kalman_count).
    results_tracked: u64,
    /// (scaled time, altitude ft) as the aircraft reported it, the last
    /// VRATE_WINDOW_S: the vertical rate is fitted to these.
    alts: VecDeque<(f64, i32)>,
    /// receiver slot → last scaled time it reported an mlat frame.
    rx_mlat: HashMap<usize, f64>,
    /// receiver slot → last scaled time it reported a sync pair.
    rx_sync: HashMap<usize, f64>,
}

/// An accepted fix (published or held back) as the track remembers it.
#[derive(Clone, Copy)]
struct Fix {
    /// Scaled time it was accepted.
    t: f64,
    /// Scaled time of the transmission it was solved from (the stamp the
    /// outputs carry). `t` trails it by the grouping window and whatever
    /// the feeders' batching added, up to a second; the velocity is fitted
    /// against this one.
    stamp: f64,
    pos: Geodetic,
    /// The fix's error, m: the larger of the solver's two estimates.
    err_m: f64,
}

/// Where the track expects the aircraft, for the 4-receiver gate.
struct Prediction {
    pos: Geodetic,
    /// Radius the fix may land in, m, before its own error is added.
    reach_m: f64,
    /// 1σ of the prediction itself, m (per axis).
    sigma_m: f64,
}

/// Fixes older than this behind the newest are not fitted: the fit is a
/// straight line, and a turning aircraft leaves a long line behind.
const FIT_WINDOW_S: f64 = 10.0;
/// The shortest span of fixes a velocity is read from; under it the timing
/// noise of two fixes is the velocity.
const FIT_MIN_SPAN_S: f64 = 2.0;
/// Fastest an aircraft is taken to fly, m/s (the speed gate's limit).
const MAX_SPEED_MPS: f64 = 400.0;
/// Hardest an aircraft is taken to turn or change speed, m/s²: 1.5 g, a
/// 55° bank. A straight-line fit misses a turning aircraft by ½·a·τ².
const MAX_ACCEL_MPS2: f64 = 15.0;
/// A track this long without a fix has starved; nothing gates against it.
const TRACK_STALE_S: f64 = 30.0;

/// Fixes kept for the velocity fit. Longer than the gate's window: a
/// velocity read from 10 s of 150 m fixes is good to 30 kt, from 20 s to
/// 10 kt. Used when the 10 s window does not pin the velocity; a turning
/// aircraft does not fit a 20 s line, and the fit says so
/// (VEL_MAX_MISFIT).
const VEL_WINDOW_S: f64 = 20.0;
/// Fewest fixes a track velocity is read from.
const VEL_MIN_FIXES: usize = 3;
/// The track is established when the fit knows the velocity to this, m/s
/// per axis (1σ). Looser than what is worth publishing as a velocity:
/// the question here is whether the fixes line up, and poor fixes (300 m)
/// need 20 s to pin a velocity to 15 m/s. Measured on the field scenario,
/// --hold-back at 15 m/s cost 26 % of the fixes, at 40 m/s 9 %, for the
/// same share of fixes over 1 km out (3.4 % and 3.2 %, against 4.6 %
/// with nothing held); with no limit it held back almost nothing bad.
const TRACK_MAX_SIGMA_MPS: f64 = 40.0;
/// A velocity is published when the fit knows it to this, m/s per axis
/// (1σ; 15 m/s is 30 kt, or 4° of track at 400 kt).
const VEL_MAX_SIGMA_MPS: f64 = 15.0;
/// How far the fixes may sit off the fitted line, as a multiple (rms) of
/// their own errors, before the line is not a track.
const VEL_MAX_MISFIT: f64 = 2.5;
/// Altitude reports kept for the vertical rate, and the shortest span of
/// them it is read from: altitudes come in 25 ft or 100 ft steps, and one
/// step over a second or two is thousands of feet per minute.
const VRATE_WINDOW_S: f64 = 20.0;
const VRATE_MIN_SPAN_S: f64 = 8.0;
/// A fix from this many receivers or fewer has no spare equation worth
/// the name (altitude fixed, three unknowns): it is what --hold-back holds
/// until the track is established.
const HOLD_MAX_RECEIVERS: usize = 4;

/// The aircraft's last altitude report may be this old for a
/// three-receiver fix. At 3000 ft/min it has moved 150 m in that time,
/// the size of ALT_SIGMA_M.
const ALT_MAX_AGE_3RX_S: f64 = 10.0;
/// Pressure altitude against height above the ellipsoid, 1σ, m. The
/// difference is the weather (a 10 hPa pressure deviation is 80 m near
/// the ground, a 10 °C temperature deviation 4 % of the height: 400 m at
/// 10 km) plus the geoid (up to 100 m); 150 m is a middling day. The
/// four-receiver solve makes the same substitution.
const ALT_SIGMA_M: f64 = 150.0;
/// A three-receiver solve waits this long after an accepted fix from four
/// receivers or more.
const THREE_RX_QUIET_S: f64 = 2.0;
/// Largest error bound (layout, timing and altitude together, 1σ) a
/// three-receiver fix may have. Measured on the field scenario, where
/// 1.4 to 1.7 % of the fixes from four receivers or more are over 1 km
/// out: of the three-receiver fixes published under a bound of 1000 m,
/// 2.8 % were; under 400 m, 2.0 %; under 300 m, 0.6 %. ADS-B aircraft
/// solved from three receivers and scored against their own positions
/// (no track, no gate but this one) say the same: 5.4 %, 3.4 % under
/// 500 m, 1.6 % under 300 m.
const MAX_ERR_3RX_M: f64 = 300.0;

/// True when a receiver at `rx` can hear an aircraft at `p`: inside the
/// 4/3-earth radio horizon for the two heights, with a fifth and 30 km to
/// spare for ducting and for a receiver's altitude being its antenna's,
/// and inside RESULT_RANGE_M.
fn within_radio_range(rx: &Geodetic, p: &Geodetic) -> bool {
    let horizon_m = 4_120.0 * (rx.alt_m.max(0.0).sqrt() + p.alt_m.max(0.0).sqrt());
    rx.haversine_m(p) <= (1.2 * horizon_m + 30_000.0).min(RESULT_RANGE_M)
}

/// What the fitted track says about an aircraft at its newest fix.
#[derive(Clone, Copy, Debug)]
struct Motion {
    /// Ground speed, m/s, and track over the ground, degrees from north.
    gs_mps: f64,
    track_deg: f64,
    /// North and east components, m/s (result messages carry these).
    vn_mps: f64,
    ve_mps: f64,
    /// The fitted position at the newest fix and its 1σ, m.
    pos: Geodetic,
    sigma_m: f64,
    /// 1σ of the velocity, m/s per axis.
    sigma_v_mps: f64,
}

/// A fix's error for the track, m. The rescaled estimate alone can come
/// out near zero on a 4-receiver fit; the geometry's bounds it.
fn fix_err_m(sol: &solve::Solution) -> f64 {
    sol.err_est_m.max(sol.err_geom_m)
}

/// A published fix, fanned out to CSV + SBS + subscribed clients.
pub struct Published {
    pub sbs_line: String,
    pub result_line: String,
    /// Connection uids that get result_line: every receiver that heard the
    /// transmission the fix was solved from, as mlat-server's
    /// forward_results does (group.receivers, not only the solving
    /// cluster), within RESULT_RANGE_M of the fix. A broadcast to every
    /// client put foreign traffic on each feeder's local map.
    pub recipients: Arc<[u64]>,
}

impl Published {
    /// True when the connection with this uid should get result_line.
    pub fn is_for(&self, uid: u64) -> bool {
        self.recipients.contains(&uid)
    }
}

pub struct State {
    /// --hold-back: a fix from HOLD_MAX_RECEIVERS receivers or fewer is
    /// published only once the aircraft's track is established. Off in
    /// State::new (the unit tests of the gates publish first fixes); main
    /// sets it from the flag, whose default is on.
    pub hold_back: bool,
    /// --min-receivers: 3 solves a frame three receivers heard, at the
    /// altitude the aircraft reports; 4 needs four. 4 in State::new, so
    /// the unit tests of the four-receiver path see only that path; main
    /// sets it from the flag.
    pub min_receivers: usize,
    /// This shard's index, carried on every emitted fix for the output
    /// task's territory gate.
    shard_id: usize,
    /// Where finished rows go (the output task owns all writers and fan-out;
    /// shards never touch files). Lossy try_send: the solver never blocks.
    out: Option<tokio::sync::mpsc::Sender<crate::shard::OutMsg>>,
    pub mlat_adsb: bool,
    /// Min-tracked offset between the output clock and the reference
    /// receiver's clock. Results are stamped from the solved reference time
    /// plus this offset; arrival-time stamping broke under zlib2's ~1 s batching
    /// (bench: flat 148 m error = 0.7 s × ground speed), and real clients
    /// batch exactly like that. Min over many messages converges to true
    /// transport latency; rises slowly to follow reference-clock drift.
    stamp_offset: HashMap<usize, f64>,
    rx_bias: Vec<RxBias>,
    /// Rolling per-receiver sync counters for the stats push: (accepted,
    /// gate-rejected). Decayed by 0.25 at each stats read, as mlat-server
    /// decays its equivalents.
    rx_sync: Vec<(f64, f64)>,
    rx_log: Vec<RxLog>,
    ac_log: HashMap<Icao, AcLog>,
    pub receivers: Vec<ReceiverInfo>,
    /// Slot generation, bumped on every reuse. Messages from a connection
    /// that lost its slot (reconnect dedupe, disconnect race) carry a stale
    /// generation and are ignored.
    gens: Vec<u32>,
    alive: Vec<bool>,
    free_slots: Vec<usize>,
    by_user: HashMap<String, usize>,
    reference: Option<usize>,
    pairs: HashMap<(usize, usize), PairModel>,
    /// Per receiver slot, the slots it holds pair models with: the clock
    /// graph's adjacency, so a conversion can be routed through a
    /// receiver outside the group without scanning every pair.
    peers: Vec<Vec<usize>>,
    syncpoints: HashMap<(String, String), SyncPoint>,
    groups: HashMap<String, Group>,
    alts_ft: HashMap<Icao, i32>,
    tracks: HashMap<Icao, Track>,
    filters: HashMap<Icao, TrackFilter>,
    /// Emit alpha-beta-smoothed twins of each row (experimental; benched
    /// losing on real data — kept opt-in).
    emit_filtered: bool,
    // Scaled output clock for accelerated replay (the bench's scoring
    // anchor expects it). At time_scale 1 this is real time.
    t0_real: Instant,
    t0_unix: f64,
    time_scale: f64,
    last_expire: Instant,
    /// Where messages and candidate fixes went, by reason (stats.rs).
    pub counters: Counters,
}

impl State {
    pub fn new(
        shard_id: usize,
        time_scale: f64,
        mlat_adsb: bool,
        emit_filtered: bool,
        epoch: (f64, Instant),
    ) -> Self {
        State {
            hold_back: false,
            min_receivers: 4,
            shard_id,
            out: None,
            stamp_offset: HashMap::new(),
            mlat_adsb,
            emit_filtered,
            rx_bias: Vec::new(),
            rx_sync: Vec::new(),
            rx_log: Vec::new(),
            ac_log: HashMap::new(),
            receivers: Vec::new(),
            gens: Vec::new(),
            alive: Vec::new(),
            free_slots: Vec::new(),
            by_user: HashMap::new(),
            reference: None,
            pairs: HashMap::new(),
            peers: Vec::new(),
            syncpoints: HashMap::new(),
            groups: HashMap::new(),
            alts_ft: HashMap::new(),
            tracks: HashMap::new(),
            filters: HashMap::new(),
            // One scaled-clock epoch for the whole process (created in main).
            // Per-shard epochs diverge by (k−1)·startup-gap at speed k;
            // measured as a flat 3 km error at 4×.
            t0_unix: epoch.0,
            t0_real: epoch.1,
            time_scale,
            last_expire: Instant::now(),
            counters: Counters::default(),
        }
    }

    pub fn set_output(&mut self, tx: tokio::sync::mpsc::Sender<crate::shard::OutMsg>) {
        self.out = Some(tx);
    }

    fn emit(&mut self, msg: crate::shard::OutMsg) {
        if let Some(tx) = &self.out {
            // Lossy by design under output pressure, and counted.
            if tx.try_send(msg).is_err() {
                self.counters.queue_full += 1;
            }
        }
    }

    /// The counter set a group belongs to: Mode S targets, or ADS-B frames
    /// multilaterated for self-truth.
    fn funnel(&mut self, df17: bool, three: bool) -> &mut Funnel {
        match (df17, three) {
            (false, false) => &mut self.counters.mlat,
            (false, true) => &mut self.counters.mlat3,
            (true, false) => &mut self.counters.adsb,
            (true, true) => &mut self.counters.adsb3,
        }
    }

    /// An altitude the aircraft reported: the one solves are done at, and
    /// a sample of the history the vertical rate is fitted to and a
    /// three-receiver fix checks the age of. One sample per change or
    /// half second (every receiver reports the same reply).
    fn note_altitude(&mut self, icao: Icao, alt_ft: i32, at_scaled: f64) {
        self.alts_ft.insert(icao, alt_ft);
        let hist = &mut self.ac_log.entry(icao).or_default().alts;
        if hist
            .back()
            .is_none_or(|&(t, a)| a != alt_ft || at_scaled - t >= 0.5)
        {
            hist.push_back((at_scaled, alt_ft));
        }
        while hist
            .front()
            .is_some_and(|&(t, _)| at_scaled - t > VRATE_WINDOW_S)
        {
            hist.pop_front();
        }
    }

    /// The counters with the gauges filled in (pair models and synced
    /// receivers as of now).
    pub fn counters_now(&self) -> Counters {
        let mut c = self.counters.clone();
        let mut usable_peers = vec![0u32; self.receivers.len()];
        for ((a, b), pm) in &self.pairs {
            if !self.alive[*a] || !self.alive[*b] {
                continue;
            }
            c.pairs += 1;
            if pm.usable() {
                c.pairs_usable += 1;
                usable_peers[*a] += 1;
            }
        }
        for (rx, n) in usable_peers.iter().enumerate() {
            if self.alive[rx] {
                c.rx_synced += u64::from(*n >= 1);
                c.rx_synced3 += u64::from(*n >= 3);
            }
        }
        c
    }

    /// The server's output clock: real time, scaled. At time_scale 1 this is
    /// plain unix time.
    pub fn scaled_now(&self) -> f64 {
        self.t0_unix + self.t0_real.elapsed().as_secs_f64() * self.time_scale
    }

    /// A new receiver's slot; None when the user is already connected,
    /// that connection is live, and nothing tells the two apart.
    pub fn add_receiver(&mut self, mut info: ReceiverInfo) -> Option<RxRef> {
        // A reconnect of the same user replaces the old slot. Who counts as
        // the same feeder: the handshake uuid when both carry one (the
        // same feeder's reconnect replaces at once, over a dead link or a
        // live one; a different uuid is a second feeder and is let in
        // under a name of its own, below). Without that, a quiet old
        // connection is a link that died without closing (real feeders
        // leave half-open sockets behind; the old connection's late
        // messages die on the generation check) and is replaced; a live
        // one is a second feeder under the same name and keeps its slot,
        // as mlat-server keeps it ("User is already connected"). Replacing
        // it made the two take turns: each replaced connection is closed
        // (0.4.7), its feeder reconnects and replaces the other, and every
        // swap threw away that receiver's clock sync.
        //
        // Default station names ("Home") collide across a network of
        // hundreds of feeders, and mlat-server's answer loses the second
        // feeder for good. A newcomer whose uuid differs from the live
        // holder's takes the name suffixed with its uuid's head, stable
        // across its own reconnects, so the operator sees the pair in
        // clients.json and both receivers keep their sync.
        if let Some(&old) = self.by_user.get(&info.user) {
            let same_feeder = matches!(
                (&self.receivers[old].uuid, &info.uuid),
                (Some(a), Some(b)) if a == b
            );
            let heard = f64::from_bits(self.receivers[old].last_read.load(Ordering::Relaxed));
            let live =
                self.alive[old] && self.scaled_now() - heard < CONNECTION_LIVE_S * self.time_scale;
            if !same_feeder && live {
                let uuid = info.uuid.as_deref().filter(|u| !u.is_empty())?;
                let tag: String = uuid
                    .chars()
                    .filter(|c| c.is_ascii_alphanumeric())
                    .take(8)
                    .collect();
                if tag.is_empty() {
                    return None;
                }
                let alias = format!("{}-{}", info.user, tag);
                // The alias may itself be held: by this feeder's own
                // previous connection (same uuid, replaced) or, with a
                // forged uuid head, by a live stranger (refused).
                if let Some(&held) = self.by_user.get(&alias) {
                    let twin = self.receivers[held].uuid.as_deref() == Some(uuid);
                    let heard =
                        f64::from_bits(self.receivers[held].last_read.load(Ordering::Relaxed));
                    let held_live = self.alive[held]
                        && self.scaled_now() - heard < CONNECTION_LIVE_S * self.time_scale;
                    if !twin && held_live {
                        return None;
                    }
                    self.remove_receiver(RxRef {
                        idx: held,
                        gen: self.gens[held],
                    });
                }
                info.user = alias;
            } else {
                self.remove_receiver(RxRef {
                    idx: old,
                    gen: self.gens[old],
                });
            }
        }
        let gps = info.gps;
        let user = info.user.clone();
        let log = RxLog {
            map_pos: map_position(&info),
            ..Default::default()
        };
        let idx = match self.free_slots.pop() {
            Some(i) => {
                self.receivers[i] = info;
                self.peers[i].clear();
                self.rx_bias[i] = RxBias::default();
                self.rx_sync[i] = (0.0, 0.0);
                self.rx_log[i] = log;
                self.gens[i] = self.gens[i].wrapping_add(1);
                self.alive[i] = true;
                i
            }
            None => {
                self.receivers.push(info);
                self.peers.push(Vec::new());
                self.rx_bias.push(RxBias::default());
                self.rx_sync.push((0.0, 0.0));
                self.rx_log.push(log);
                self.gens.push(0);
                self.alive.push(true);
                self.receivers.len() - 1
            }
        };
        self.by_user.insert(user, idx);
        match self.reference {
            None => self.reference = Some(idx),
            Some(r) if gps && !self.receivers[r].gps => self.reference = Some(idx),
            _ => {}
        }
        Some(RxRef {
            idx,
            gen: self.gens[idx],
        })
    }

    pub fn remove_receiver(&mut self, r: RxRef) {
        if !self.live(r) {
            return;
        }
        let rx = r.idx;
        self.alive[rx] = false;
        self.drop_pairs(rx);
        self.forget_pending(rx);
        for a in self.ac_log.values_mut() {
            a.rx_mlat.remove(&rx);
            a.rx_sync.remove(&rx);
        }
        let log = &mut self.rx_log[rx];
        log.sync = HashMap::new();
        log.mlat = HashMap::new();
        self.stamp_offset.remove(&rx);
        if self.by_user.get(&self.receivers[rx].user) == Some(&rx) {
            self.by_user.remove(&self.receivers[rx].user);
        }
        self.free_slots.push(rx);
    }

    fn live(&self, r: RxRef) -> bool {
        r.idx < self.receivers.len() && self.alive[r.idx] && self.gens[r.idx] == r.gen
    }

    /// The receiver's clock is not the one it was: a jump, an epoch
    /// rollover, or a decoder that changed mode. In the last case the
    /// client names the new clock's frequency. mlat-client starts in its
    /// default mode and reports what the Beast stream turns out to be
    /// ("Decoder mode changed to RADARCAPE", 1 GHz) a moment after the
    /// handshake, which only carried the configured type; 0.4.9 ignored
    /// the frequency and read such a receiver's nanoseconds as 12 MHz
    /// counts, so none of its pair models ever held.
    pub fn clock_reset(&mut self, r: RxRef, freq_hz: Option<f64>) {
        if !self.live(r) {
            return;
        }
        if let Some(f) = freq_hz.filter(|f| (1e6..=1e10).contains(f)) {
            let info = &mut self.receivers[r.idx];
            info.freq_hz = f;
            // 1 GHz is the GPS-disciplined Radarcape clock.
            info.gps = f == 1e9;
            info.jitter_s = if info.gps { 30e-9 } else { 150e-9 };
        }
        self.counters.intake.clock_resets += 1;
        self.drop_pairs(r.idx);
        self.forget_pending(r.idx);
    }

    /// Forget every pair model of a slot, and its place in the clock graph.
    fn drop_pairs(&mut self, rx: usize) {
        self.pairs.retain(|(a, b), _| *a != rx && *b != rx);
        for peer in std::mem::take(&mut self.peers[rx]) {
            self.peers[peer].retain(|p| *p != rx);
        }
    }

    /// Drop a slot's in-flight timestamps (sync points up to 4 s, groups
    /// for one window). They are in a clock that no longer holds: after a
    /// clock reset, or after a disconnect, when a reconnect of the same
    /// user takes the slot straight back and the liveness check alone
    /// would pair the old times with the new clock.
    fn forget_pending(&mut self, rx: usize) {
        for sp in self.syncpoints.values_mut() {
            sp.reporters.retain(|r| r.0 != rx);
        }
        for g in self.groups.values_mut() {
            g.entries.retain(|e| e.0 != rx);
        }
    }

    /// A sync message from receiver `rx`: the same DF17 even/odd pair seen by
    /// several receivers is the shared event that trains pair clocks.
    pub fn on_sync(
        &mut self,
        r: RxRef,
        et: f64,
        ot: f64,
        em_hex: &str,
        om_hex: &str,
        at_scaled: f64,
    ) {
        if !self.live(r) {
            return;
        }
        let rx = r.idx;
        self.counters.intake.sync_msgs += 1;
        let (Ok(em), Ok(om)) = (hex::decode(em_hex), hex::decode(om_hex)) else {
            self.counters.intake.sync_invalid += 1;
            return;
        };
        let (Some(de), Some(do_)) = (
            mb_modes::decode::parse_df17_airborne(&em),
            mb_modes::decode::parse_df17_airborne(&om),
        ) else {
            self.counters.intake.sync_invalid += 1;
            return;
        };
        if de.icao != do_.icao || de.odd || !do_.odd {
            self.counters.intake.sync_invalid += 1;
            return;
        }
        self.rx_log[rx].msgs += 1;
        self.rx_log[rx].sync.insert(de.icao, at_scaled);
        {
            let a = self.ac_log.entry(de.icao).or_default();
            a.seen = at_scaled;
            a.rx_sync.insert(rx, at_scaled);
        }
        // Both decodes of the pair — each message gets its own position for
        // the propagation correction (aircraft move ~150 m between them).
        let even = (de.cpr_lat, de.cpr_lon);
        let odd = (do_.cpr_lat, do_.cpr_lon);
        let (Some(pe), Some(po)) = (
            mb_modes::cpr::global_decode_airborne(even, odd, false),
            mb_modes::cpr::global_decode_airborne(even, odd, true),
        ) else {
            self.counters.intake.sync_invalid += 1;
            return;
        };
        let alt_m = de.alt_ft.unwrap_or(0) as f64 * 0.3048;
        let pos_e = Geodetic {
            lat_deg: pe.0,
            lon_deg: pe.1,
            alt_m,
        }
        .to_ecef();
        let pos_o = Geodetic {
            lat_deg: po.0,
            lon_deg: po.1,
            alt_m,
        }
        .to_ecef();

        let freq = self.receivers[rx].freq_hz;
        let rxe = self.receivers[rx].ecef;
        let te = et / freq - dist(&rxe, &pos_e) / C_MPS;
        let to = ot / freq - dist(&rxe, &pos_o) / C_MPS;

        if let Some(alt) = de.alt_ft {
            self.note_altitude(de.icao, alt, at_scaled);
        }
        if self.mlat_adsb {
            // Feed the even DF17 into the mlat grouping path as well: its
            // per-receiver timestamps make ADS-B aircraft multilateratable,
            // and their broadcast position scores the solve (selftruth.csv).
            // The reference is the position this frame carries. 0.4.9
            // scored against the newest position the aircraft had
            // broadcast by the time the group was solved, a window later:
            // a different message, up to a second (250 m at jet speed) on.
            // The self-truth error then read above the true one (lab: p90
            // 160 m against 38 m on the Mode S targets of the same sky).
            self.group_frame(r, et, em_hex, at_scaled);
            if let Some(g) = self.groups.get_mut(em_hex) {
                g.claimed = Some(Geodetic {
                    lat_deg: pe.0,
                    lon_deg: pe.1,
                    alt_m,
                });
            }
        }

        let sp = self
            .syncpoints
            .entry((em_hex.to_string(), om_hex.to_string()))
            .or_insert_with(|| SyncPoint {
                created: Instant::now(),
                reporters: Vec::new(),
            });
        // Train every pair this receiver now shares the event with, capped
        // at 15 reporters per syncpoint (mlat-server's MAX_SYNC_AC). Uncapped,
        // pair training grows as k² and dominated CPU at 60 co-hearing
        // receivers; 15 reporters give the models more observations than
        // they need.
        if sp.reporters.len() >= 15 {
            return;
        }
        let others: Vec<(usize, f64, f64)> = sp.reporters.clone();
        sp.reporters.push((rx, te, to));
        for (rx2, te2, to2) in others {
            if rx2 == rx || !self.alive[rx2] {
                continue;
            }
            for (a, b, ta, tb) in [(rx, rx2, te, te2), (rx, rx2, to, to2)] {
                if !self.pairs.contains_key(&(a, b)) {
                    self.peers[a].push(b);
                    self.peers[b].push(a);
                }
                let fwd = self.pairs.entry((a, b)).or_default();
                let ok = fwd.push(ta, tb);
                if !ok && fwd.is_empty() {
                    self.counters.intake.pair_resets += 1;
                }
                self.pairs.entry((b, a)).or_default().push(tb, ta);
                let slot = &mut self.rx_sync[rx];
                let a = self.ac_log.entry(de.icao).or_default();
                if ok {
                    slot.0 += 1.0;
                    a.sync_good += 1.0;
                } else {
                    slot.1 += 1.0;
                    a.sync_bad += 1.0;
                    self.counters.intake.sync_outliers += 1;
                }
                self.counters.intake.sync_obs += 1;
            }
        }
    }

    /// An mlat message from a receiver.
    pub fn on_mlat(&mut self, r: RxRef, t_counts: f64, m_hex: &str, at_scaled: f64) {
        if self.live(r) {
            self.counters.intake.mlat_msgs += 1;
            self.group_frame(r, t_counts, m_hex, at_scaled);
        }
    }

    /// Group identical frames across receivers: `mlat` messages, and the
    /// even frame of each sync pair when ADS-B is multilaterated too.
    fn group_frame(&mut self, r: RxRef, t_counts: f64, m_hex: &str, at_scaled: f64) {
        if !self.live(r) {
            return;
        }
        let rx = r.idx;
        let Ok(m) = hex::decode(m_hex) else {
            self.counters.intake.mlat_invalid += 1;
            return;
        };
        let Some(df) = mb_modes::decode::df_of(&m) else {
            self.counters.intake.mlat_invalid += 1;
            return;
        };
        let unused = |c: &mut Counters| {
            c.intake.mlat_unused += 1;
            c.mlat_df_unused[usize::from(df & 31)] += 1;
        };
        // DF17 comes in here from sync pairs when ADS-B is multilaterated
        // for self-truth; as an `mlat` message it is not used (an aircraft
        // with ADS-B positions needs no MLAT), nor is DF18.
        let parsed = match df {
            17 if self.mlat_adsb => {
                mb_modes::decode::parse_df17_airborne(&m).map(|d| mb_modes::decode::MlatFrame {
                    df,
                    icao: d.icao,
                    alt_ft: None,
                })
            }
            17 | 18 => None,
            _ => mb_modes::decode::parse_mlat(&m),
        };
        let Some(frame) = parsed else {
            unused(&mut self.counters);
            return;
        };
        let icao = frame.icao;
        if let Some(alt) = frame.alt_ft {
            self.note_altitude(icao, alt, at_scaled);
        }
        self.counters.mlat_df_used[usize::from(df & 31)] += 1;
        self.rx_log[rx].msgs += 1;
        self.rx_log[rx].mlat.insert(icao, at_scaled);
        {
            let a = self.ac_log.entry(icao).or_default();
            a.seen = at_scaled;
            a.mlat_msgs += 1;
            a.rx_mlat.insert(rx, at_scaled);
        }
        let t_s = t_counts / self.receivers[rx].freq_hz;
        let g = self
            .groups
            .entry(m_hex.to_string())
            .or_insert_with(|| Group {
                created: Instant::now(),
                icao,
                df17: df == 17,
                entries: Vec::new(),
                claimed: None,
            });
        g.entries.push((rx, t_s, at_scaled));
    }

    /// One receiver's stats-push fields: (peer_count, outlier_percent,
    /// quarantined). Reading decays the rolling counters.
    pub fn receiver_stats(&mut self, r: RxRef) -> Option<(usize, f64, bool)> {
        if !self.live(r) {
            return None;
        }
        let rx = r.idx;
        let peers = self
            .pairs
            .keys()
            .filter(|(a, b)| *a == rx && self.alive[*b])
            .count();
        let (acc, rej) = self.rx_sync[rx];
        let outlier_percent = if acc + rej > 0.0 {
            100.0 * rej / (acc + rej)
        } else {
            0.0
        };
        self.rx_sync[rx] = (acc * 0.25, rej * 0.25);
        let b = self.rx_bias[rx];
        let quarantined = b.n >= QUARANTINE_MIN_N && b.mad_s > QUARANTINE_MAD_S;
        Some((peers, outlier_percent, quarantined))
    }

    pub fn live_receivers(&self) -> usize {
        self.alive.iter().filter(|a| **a).count()
    }

    /// Sweep: solve groups older than the window, expire stale sync points,
    /// and every EXPIRE_EVERY_S drop aircraft not heard for AC_EXPIRE_S.
    pub fn sweep(&mut self, window: std::time::Duration) {
        let now = Instant::now();
        self.syncpoints
            .retain(|_, sp| now.duration_since(sp.created).as_secs_f64() < 4.0);
        if now.duration_since(self.last_expire).as_secs_f64() >= EXPIRE_EVERY_S {
            self.last_expire = now;
            let scaled = self.scaled_now();
            self.expire_at(scaled);
        }

        let ready: Vec<String> = self
            .groups
            .iter()
            .filter(|(_, g)| now.duration_since(g.created) >= window)
            .map(|(k, _)| k.clone())
            .collect();
        for key in ready {
            let g = self.groups.remove(&key).expect("just listed");
            self.solve_group(&g);
        }
    }

    /// Publication gates, ported from mlat-server: solve backoff per
    /// aircraft, a covariance error ceiling, and the accuracy-scaled rate
    /// rule `elapsed/20 < err/max_err → skip`.
    const RESOLVE_BACKOFF_S: f64 = 0.4; // mlat-server uses 0.7; 0.4 keeps more update rate
    const MAX_ERR_M: f64 = 10_000.0;
    /// Throttle scale. mlat-server throttles with err/10 km, but its error
    /// estimates run ~9× above the true error (measured on the lab
    /// scenario), so its effective strictness is ~err_true/1.1 km. The
    /// estimates here are calibrated; this scale matches the effective
    /// strictness, not the written constant.
    const THROTTLE_SCALE_M: f64 = 1_500.0;

    fn solve_group(&mut self, g: &Group) {
        // The reference receiver is elected per group, not globally. A
        // single global reference only serves receivers that co-hear
        // aircraft with it; on continental geometry (LocaRDS, 316 receivers)
        // 2.17 M sync observations produced zero solves. The receivers of
        // one group heard the same transmission, so they are neighbors; the
        // member with the most usable direct pair models to the other
        // members becomes the reference.
        const CLUSTER_SPAN_S: f64 = 2.5e-3;

        let mut members: Vec<usize> = Vec::new();
        for &(rx, _, _) in &g.entries {
            if !members.contains(&rx) {
                members.push(rx);
            }
        }
        {
            let f = self.funnel(g.df17, false);
            f.groups += 1;
            match members.len() {
                1 => f.rx1 += 1,
                2 => f.rx2 += 1,
                3 => f.rx3 += 1,
                _ => {}
            }
        }
        if members.len() < self.min_receivers {
            return;
        }
        let local_ref = *members
            .iter()
            .max_by_key(|&&cand| {
                members
                    .iter()
                    .filter(|&&other| {
                        other != cand && self.pairs.get(&(other, cand)).is_some_and(|p| p.usable())
                    })
                    .count()
            })
            .expect("nonempty");

        let mut conv: Vec<(usize, f64, f64, f64)> = Vec::new(); // (rx, t_ref, sigma, at_scaled)
        for &(rx, t_s, at_scaled) in &g.entries {
            let t_ref = if rx == local_ref {
                Some((t_s, self.receivers[rx].jitter_s))
            } else if let Some(direct) = self
                .pairs
                .get(&(rx, local_ref))
                .and_then(|p| p.convert(t_s))
            {
                Some(direct)
            } else {
                // Two-hop: route through a receiver that pairs with both
                // ends. The sigmas add in quadrature, so the detour's
                // extra uncertainty flows into the solve weights. Any
                // receiver in the clock graph will do: a clock model
                // converts any reading, whether or not that receiver
                // heard this frame. Up to 0.4.9 only the group's own
                // members were tried, and a group of four or five rarely
                // holds the one receiver two of them both sync with
                // (field scenario: one group in six with four receivers or
                // more was dropped unsynced); mlat-server routes through
                // its whole sync graph.
                let mut best: Option<(f64, f64)> = None;
                for &h in &self.peers[rx] {
                    if h == local_ref || !self.alive[h] {
                        continue;
                    }
                    let hop1 = self.pairs.get(&(rx, h)).and_then(|p| p.convert(t_s));
                    let Some((t1, s1)) = hop1 else { continue };
                    let hop2 = self.pairs.get(&(h, local_ref)).and_then(|p| p.convert(t1));
                    let Some((t2, s2)) = hop2 else { continue };
                    let sig = (s1 * s1 + s2 * s2).sqrt();
                    if best.is_none_or(|(_, bs)| sig < bs) {
                        best = Some((t2, sig));
                    }
                }
                best
            };
            if let Some((t, sigma)) = t_ref {
                conv.push((rx, t, sigma.max(self.receivers[rx].jitter_s), at_scaled));
            }
        }
        if conv.len() < self.min_receivers {
            self.funnel(g.df17, false).unsynced += 1;
            return;
        }
        conv.sort_by(|a, b| a.1.total_cmp(&b.1));

        let mut i = 0;
        while i < conv.len() {
            let start_t = conv[i].1;
            let mut j = i;
            while j < conv.len() && conv[j].1 - start_t <= CLUSTER_SPAN_S {
                j += 1;
            }
            self.solve_cluster(g.icao, g.df17, local_ref, &conv[i..j], &members, g.claimed);
            i = j;
        }
    }

    /// A 4-receiver fix, with no spare equation to catch a bad receiver, is
    /// published only where the track can put the aircraft: inside the
    /// prediction's own uncertainty and the fix's (3σ, at least 500 m) plus
    /// the reach the motion model leaves open.
    fn four_rx_consistent(&self, pred: &Prediction, sol: &solve::Solution) -> bool {
        const GATE_SIGMAS: f64 = 3.0;
        const GATE_FLOOR_M: f64 = 500.0;
        let sigma = fix_err_m(sol).hypot(pred.sigma_m);
        sol.pos.haversine_m(&pred.pos) <= (GATE_SIGMAS * sigma).max(GATE_FLOOR_M) + pred.reach_m
    }

    /// A fix from three receivers.
    ///
    /// Three arrival times and the reported altitude give a position
    /// exactly, usually two of them, and nothing is left over to check
    /// either: no residual, no leave-one-out. What can be checked is
    /// checked instead, each under its own counter:
    ///
    /// - Which position. Every exact solution is found (solve::solve_three)
    ///   and one outside the radio range of any of the three receivers is
    ///   discarded: they heard the aircraft. If two remain, the track
    ///   decides when exactly one agrees with it; otherwise there is no
    ///   fix (`ambiguous`), and none either when no solution is in range
    ///   (`out_of_range`).
    /// - How good. The error is bounded from what is known beforehand:
    ///   the receiver layout and the stated timing errors (err_geom_m,
    ///   scaled up when these receivers have been fitting worse than
    ///   stated, never down), and the altitude. The aircraft reports
    ///   pressure altitude and the solve needs height above the
    ///   ellipsoid; the two differ with the weather and the geoid,
    ///   ALT_SIGMA_M (1σ) is assumed, and its effect on this fix is
    ///   measured by solving again that much higher. With four receivers
    ///   the same error is partly absorbed by the spare equation; with
    ///   three it moves the fix by its full geometric lever, which grows
    ///   as the aircraft gets close to overhead of a baseline. Over
    ///   MAX_ERR_3RX_M there is no fix (`geometry`).
    ///
    /// The fix then passes the same gates as a four-receiver one (rate,
    /// track, speed) with that bound as its error, and is published only
    /// on an established track (always, not just under --hold-back).
    ///
    /// Err(None): refused and counted here.
    fn solve_three(
        &mut self,
        obs: &[Observation],
        rx_ids: &[usize],
        alt_m: f64,
        init: Geodetic,
        gate: Option<&Prediction>,
        df17: bool,
    ) -> Result<solve::Solution, Option<solve::Fail>> {
        let found = solve::solve_three(obs, alt_m, init);
        if found.is_empty() {
            return Err(Some(solve::Fail::Residual));
        }
        let mut in_range: Vec<solve::Solution> = found
            .into_iter()
            .filter(|s| {
                rx_ids
                    .iter()
                    .all(|&rx| within_radio_range(&self.receivers[rx].geo, &s.pos))
            })
            .collect();
        if in_range.is_empty() {
            self.funnel(df17, true).out_of_range += 1;
            return Err(None);
        }
        // Bound each candidate's error before judging it against the
        // track: the gate needs it.
        let prior_scale = (rx_ids
            .iter()
            .map(|&rx| 1.0 + self.rx_bias[rx].excess_var)
            .sum::<f64>()
            / rx_ids.len() as f64)
            .max(1.0)
            .sqrt();
        for s in &mut in_range {
            let lever_m = solve::solve(obs, alt_m + ALT_SIGMA_M, s.pos)
                .map_or(f64::INFINITY, |raised| raised.pos.haversine_m(&s.pos));
            s.err_est_m = (prior_scale * s.err_geom_m).hypot(lever_m);
        }
        let mut sol = if in_range.len() == 1 {
            in_range.pop().expect("one")
        } else {
            let mut agree: Vec<solve::Solution> = match gate {
                Some(pred) => in_range
                    .into_iter()
                    .filter(|s| self.four_rx_consistent(pred, s))
                    .collect(),
                None => Vec::new(),
            };
            if agree.len() != 1 {
                self.funnel(df17, true).ambiguous += 1;
                return Err(None);
            }
            agree.pop().expect("one")
        };
        if sol.err_est_m.is_nan() || sol.err_est_m > MAX_ERR_3RX_M {
            self.funnel(df17, true).geometry += 1;
            return Err(None);
        }
        // The layout's bound is part of the whole; never above it.
        sol.err_geom_m = sol.err_geom_m.min(sol.err_est_m);
        Ok(sol)
    }

    /// Where the published fixes put the aircraft at `now`; None when the
    /// track has none, or has starved (TRACK_STALE_S), and a 4-receiver fix
    /// has nothing to agree with.
    ///
    /// A weighted straight-line fit over the last FIT_WINDOW_S of fixes
    /// gives position and velocity together, with the prediction interval
    /// of a line fit: it widens as the forecast reaches past the fixes, so
    /// a refused fix makes the next gate wider, never narrower. A turn is
    /// covered by the acceleration bound, ½·a·τ² from the fit's centre.
    /// Two fixes alone, a few hundred ms apart, carry their timing noise as
    /// a velocity (0.4.6 and 0.4.7 extrapolated those, and refused every
    /// 4-receiver fix after them until the track starved). With no velocity yet, the
    /// fix only has to be reachable from the last one.
    fn track_prediction(&self, icao: Icao, alt_m: f64, now: f64) -> Option<Prediction> {
        let fixes = &self.ac_log.get(&icao)?.fixes;
        let last = *fixes.back()?;
        let horizon = now - last.t;
        if !(0.0..TRACK_STALE_S).contains(&horizon) {
            return None;
        }
        // Local east/north metres around the last fix; longitude taken the
        // short way round, so a track across the antimeridian stays whole.
        let m_lat = 111_320.0;
        let m_lon = m_lat * last.pos.lat_deg.to_radians().cos().max(0.05);
        let local = |p: &Geodetic| {
            let dlon = (p.lon_deg - last.pos.lon_deg + 540.0).rem_euclid(360.0) - 180.0;
            (dlon * m_lon, (p.lat_deg - last.pos.lat_deg) * m_lat)
        };
        let at = |e: f64, n: f64| Geodetic {
            lat_deg: last.pos.lat_deg + n / m_lat,
            lon_deg: (last.pos.lon_deg + e / m_lon + 540.0).rem_euclid(360.0) - 180.0,
            alt_m,
        };
        let reachable = Prediction {
            pos: Geodetic { alt_m, ..last.pos },
            reach_m: MAX_SPEED_MPS * horizon,
            sigma_m: last.err_m,
        };
        let window: Vec<&Fix> = fixes
            .iter()
            .filter(|f| last.t - f.t <= FIT_WINDOW_S)
            .collect();
        if last.t - window[0].t < FIT_MIN_SPAN_S {
            return Some(reachable);
        }
        // Weights 1/σ², σ floored: a 4-receiver solve's own estimate rests
        // on one spare equation and can come out near zero.
        let w = |f: &Fix| 1.0 / f.err_m.max(100.0).powi(2);
        let sw: f64 = window.iter().map(|f| w(f)).sum();
        let t_mid = window.iter().map(|f| w(f) * f.t).sum::<f64>() / sw;
        let sxx: f64 = window.iter().map(|f| w(f) * (f.t - t_mid).powi(2)).sum();
        let (mut e_mid, mut n_mid, mut ve, mut vn) = (0.0, 0.0, 0.0, 0.0);
        for f in &window {
            let (e, n) = local(&f.pos);
            e_mid += w(f) * e / sw;
            n_mid += w(f) * n / sw;
            ve += w(f) * (f.t - t_mid) * e / sxx;
            vn += w(f) * (f.t - t_mid) * n / sxx;
        }
        // Faster than any aircraft: a bad fix is in the window.
        if ve.hypot(vn) > MAX_SPEED_MPS {
            return Some(reachable);
        }
        let tau = now - t_mid;
        Some(Prediction {
            pos: at(e_mid + ve * tau, n_mid + vn * tau),
            reach_m: 0.5 * MAX_ACCEL_MPS2 * tau * tau,
            sigma_m: (1.0 / sw + tau * tau / sxx).sqrt(),
        })
    }

    /// Speed and track over the ground from the aircraft's accepted
    /// fixes, when they make a track: at least VEL_MIN_FIXES of them over
    /// FIT_MIN_SPAN_S, on one straight line to within their own errors, at
    /// a speed an aircraft flies, and enough of them that the velocity is
    /// known to TRACK_MAX_SIGMA_MPS. None until then: the track is not
    /// established, and a low-confidence fix is held back. (The velocity
    /// itself is published once it is known to VEL_MAX_SIGMA_MPS.)
    ///
    /// A weighted straight-line fit against the fixes' transmission times.
    /// The last FIT_WINDOW_S of fixes is used when it pins the velocity
    /// well enough to publish: a short line follows a turn (an orbiting
    /// helicopter's track read 14° behind over 20 s). Otherwise the last
    /// VEL_WINDOW_S, and the short fit again if the long one is no line.
    fn track_motion(&self, icao: Icao) -> Option<Motion> {
        let fixes = &self.ac_log.get(&icao)?.fixes;
        let last = *fixes.back()?;
        let over = |span: f64| {
            let window: Vec<&Fix> = fixes
                .iter()
                .filter(|f| (0.0..=span).contains(&(last.stamp - f.stamp)))
                .collect();
            motion_fit(&window, &last)
        };
        let short = over(FIT_WINDOW_S);
        if short.is_some_and(|m| m.sigma_v_mps <= VEL_MAX_SIGMA_MPS) {
            return short;
        }
        over(VEL_WINDOW_S).or(short)
    }

    /// Vertical rate, ft/min, from the altitudes the aircraft reported
    /// over the last VRATE_WINDOW_S (a least-squares slope); None without
    /// VRATE_MIN_SPAN_S of them or a report in the last 5 s.
    fn vertical_rate_fpm(&self, icao: Icao, now: f64) -> Option<f64> {
        let alts = &self.ac_log.get(&icao)?.alts;
        let (first, last) = (alts.front()?, alts.back()?);
        if alts.len() < 3 || last.0 - first.0 < VRATE_MIN_SPAN_S || now - last.0 > 5.0 {
            return None;
        }
        let n = alts.len() as f64;
        let t_mid = alts.iter().map(|a| a.0).sum::<f64>() / n;
        let a_mid = alts.iter().map(|a| f64::from(a.1)).sum::<f64>() / n;
        let sxx: f64 = alts.iter().map(|a| (a.0 - t_mid).powi(2)).sum();
        let sxy: f64 = alts
            .iter()
            .map(|a| (a.0 - t_mid) * (f64::from(a.1) - a_mid))
            .sum();
        Some(60.0 * sxy / sxx)
    }

    /// Connection uids of a group's live receivers in range of the fix:
    /// who gets the result.
    fn recipients(&self, members: &[usize], fix: &Geodetic) -> Arc<[u64]> {
        members
            .iter()
            .filter(|&&rx| {
                self.alive[rx] && self.receivers[rx].geo.haversine_m(fix) <= RESULT_RANGE_M
            })
            .map(|&rx| self.receivers[rx].uid)
            .collect()
    }

    /// Drop every trace of aircraft not heard for AC_EXPIRE_S, and the
    /// per-receiver interest older than INTEREST_S. Every write to
    /// alts_ft, tracks and filters follows a touch of the
    /// aircraft's ac_log entry, so ac_log membership is the one rule. Ran
    /// only from the work-dir export before, so a hub without --work-dir
    /// never expired anything, and the solver maps never expired at
    /// all.
    fn expire_at(&mut self, now: f64) {
        let fresh = |t: &f64| now - *t < INTEREST_S;
        self.ac_log.retain(|_, a| now - a.seen < AC_EXPIRE_S);
        let alive = &self.alive;
        for a in self.ac_log.values_mut() {
            a.rx_mlat.retain(|rx, t| fresh(t) && alive[*rx]);
            a.rx_sync.retain(|rx, t| fresh(t) && alive[*rx]);
        }
        let live = &self.ac_log;
        self.alts_ft.retain(|k, _| live.contains_key(k));
        self.tracks.retain(|k, _| live.contains_key(k));
        self.filters.retain(|k, _| live.contains_key(k));
        for (i, log) in self.rx_log.iter_mut().enumerate() {
            if !alive[i] {
                continue;
            }
            log.sync.retain(|_, t| fresh(t));
            log.mlat.retain(|_, t| fresh(t));
        }
    }

    fn solve_cluster(
        &mut self,
        icao: Icao,
        cluster_is_df17: bool,
        local_ref: usize,
        cluster: &[(usize, f64, f64, f64)],
        members: &[usize],
        claimed: Option<Geodetic>,
    ) {
        // One observation per receiver: earliest (direct path; any duplicate
        // within a cluster would be multipath in the real world).
        let mut seen = std::collections::HashSet::new();
        let mut obs: Vec<Observation> = Vec::new();
        let mut users: Vec<String> = Vec::new();
        let mut rx_ids: Vec<usize> = Vec::new();
        let mut benched: Vec<(usize, f64)> = Vec::new();
        let mut stamp = f64::INFINITY;
        for &(rx, t, sigma, at_scaled) in cluster {
            if !seen.insert(rx) || !self.alive[rx] {
                continue;
            }
            // Apply the learned systematic bias: residual = predicted −
            // measured, so a positive stable residual means this receiver's
            // effective range is modeled too long — advance its clock reading.
            let b = self.rx_bias[rx];
            if b.n >= QUARANTINE_MIN_N && b.mad_s > QUARANTINE_MAD_S {
                benched.push((rx, t)); // quarantined: scored, not used
                continue;
            }
            obs.push(Observation {
                rx: self.receivers[rx].ecef,
                t_s: t + b.bias_s,
                // Folding the learned residual variance into this weight
                // measured worse on the hostile scenario (109/336/910 vs
                // 105/293/852 m): the pair-model sigma already carries the
                // receiver's scatter, and counting it twice flattens the
                // weights. Scalar bias only.
                err_s: sigma,
            });
            users.push(self.receivers[rx].user.clone());
            rx_ids.push(rx);
            stamp = stamp.min(at_scaled);
        }
        if obs.len() < self.min_receivers {
            self.funnel(cluster_is_df17, false).small += 1;
            return;
        }
        // Exactly three: a fix with no spare measurement (solve_three).
        let three = obs.len() == 3;
        // Content-time stamping: solved reference time + min-tracked offset,
        // tracked per reference receiver (each local reference is its own
        // clock domain).
        let t_ref_min = obs.iter().map(|o| o.t_s).fold(f64::INFINITY, f64::min);
        let delta = stamp - t_ref_min;
        let off = match self.stamp_offset.get(&local_ref) {
            None => delta,
            Some(&o) if delta < o => delta, // faster path observed: snap down
            Some(&o) => o + 0.001 * (delta - o), // rise slowly (clock drift)
        };
        self.stamp_offset.insert(local_ref, off);
        let stamp = t_ref_min + off;
        if std::env::var("MB_DEBUG_STAMP").is_ok() && self.counters.mlat.accepted < 5 {
            let wall = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs_f64())
                .unwrap_or(0.0);
            eprintln!(
                "STAMP dbg: t_ref_min={t_ref_min:.3} off={off:.3} stamp={stamp:.3} scaled_now={:.3} wall={wall:.3} arrival_at_scaled={:.3}",
                self.scaled_now(),
                cluster.first().map(|c| c.3).unwrap_or(0.0)
            );
        }
        // Cap the solve size (mlat-server MAX_GROUP = 15): beyond ~16
        // receivers the extra observations add little geometry and quadratic
        // solve time. Keep the most precise ones.
        if obs.len() > 16 {
            let mut idx: Vec<usize> = (0..obs.len()).collect();
            idx.sort_by(|&a, &b| obs[a].err_s.total_cmp(&obs[b].err_s));
            idx.truncate(16);
            idx.sort_unstable();
            obs = idx.iter().map(|&i| obs[i]).collect();
            users = idx.iter().map(|&i| users[i].clone()).collect();
            rx_ids = idx.iter().map(|&i| rx_ids[i]).collect();
        }
        let now_scaled = self.scaled_now();
        let track = *self.tracks.entry(icao).or_default();
        let Some(&alt_ft) = self.alts_ft.get(&icao) else {
            // No altitude yet: wait for a reply that carries one.
            self.funnel(cluster_is_df17, three).no_altitude += 1;
            return;
        };
        // A three-receiver fix is as good as its altitude: the aircraft
        // must have reported one in the last ALT_MAX_AGE_3RX_S.
        if three
            && self
                .ac_log
                .get(&icao)
                .and_then(|a| a.alts.back())
                .is_none_or(|&(t, _)| now_scaled - t > ALT_MAX_AGE_3RX_S)
        {
            self.funnel(cluster_is_df17, true).alt_stale += 1;
            return;
        }
        let alt_m = alt_ft as f64 * 0.3048;
        // A 4-receiver solve on a live track is gated by the track (below).
        let gate = if obs.len() <= 4 {
            self.track_prediction(icao, alt_m, now_scaled)
        } else {
            None
        };
        let gated = gate.is_some() && !three;
        let last_attempt = if three {
            track
                .last_attempt_scaled
                .max(track.last_gated_attempt_scaled)
                .max(track.last_three_attempt_scaled)
        } else if gated {
            track
                .last_attempt_scaled
                .max(track.last_gated_attempt_scaled)
        } else {
            track.last_attempt_scaled
        };
        if now_scaled - last_attempt < Self::RESOLVE_BACKOFF_S
            || (three && now_scaled - track.last_full_time_scaled < THREE_RX_QUIET_S)
        {
            self.funnel(cluster_is_df17, three).backoff += 1;
            return;
        }
        // A 4-receiver solve fits 3 unknowns (lat, lon, t_tx; altitude is
        // fixed) to 4 arrivals: one spare equation, too few to leave a bad
        // receiver out (that needs 5). Measured on real data, such solves
        // made most of the ghosts and tail error (74 gross, p99 1.2 km), so
        // they were refused until the track had starved 30 s. On a sparse
        // network most aircraft are heard by exactly 4 receivers, and that
        // refusal froze them to one fix per 30 s.
        // They are solved now and published when they agree with the track
        // (four_rx_consistent, below). An aircraft without a live track
        // starts one from them, as from any fix.
        // A gated attempt stamps its own backoff: were it refused, the
        // shared one would hold back the aircraft's next frame (0.4.6 lost
        // 5-receiver fixes that way).
        {
            let t = self.tracks.get_mut(&icao).expect("entry above");
            if three {
                t.last_three_attempt_scaled = now_scaled;
            } else if gated {
                t.last_gated_attempt_scaled = now_scaled;
            } else {
                t.last_attempt_scaled = now_scaled;
            }
        }
        // Warm start from the last accepted fix when fresh (< 60 s), as in
        // mlat-server; else start from the receivers' centroid.
        let init = match track.last_pos {
            Some(p) if now_scaled - track.last_time_scaled < 60.0 => Geodetic { alt_m, ..p },
            _ => {
                // Centroid of the observing receivers, by slot. A lookup by
                // user name scanned every slot per member and could land on
                // a freed slot that once held the same name. Averaged in
                // ECEF: a mean of longitudes across the antimeridian lands on
                // the far side of the earth.
                let n = rx_ids.len() as f64;
                let (x, y, z) = rx_ids.iter().fold((0.0, 0.0, 0.0), |(x, y, z), &i| {
                    let e = self.receivers[i].ecef;
                    (x + e.x, y + e.y, z + e.z)
                });
                let c = Ecef {
                    x: x / n,
                    y: y / n,
                    z: z / n,
                }
                .to_geodetic();
                Geodetic { alt_m, ..c }
            }
        };
        let is_df17_group = cluster_is_df17;
        self.funnel(is_df17_group, three).solves += 1;
        let solved = if three {
            self.solve_three(&obs, &rx_ids, alt_m, init, gate.as_ref(), is_df17_group)
        } else {
            solve::solve_robust(&obs, alt_m, init).map_err(Some)
        };
        match solved {
            Ok(sol) => {
                // What these receivers' residuals have been running at,
                // for the published estimate; then this solve's own are
                // added to the record. Every solve counts, before any
                // gate: the gates below prefer small residuals, and a
                // record kept of their survivors would read low. (A
                // leave-one-out solve's residuals no longer line up with
                // the receivers and are skipped.)
                let n = rx_ids.len() as f64;
                let prior_scale2 = rx_ids
                    .iter()
                    .map(|&rx| 1.0 + self.rx_bias[rx].excess_var)
                    .sum::<f64>()
                    / n;
                // Three receivers leave no residual to rescale by:
                // solve_three has put the bound from the layout and the
                // altitude in err_est_m, and that is what is published.
                let err_report_m = if three {
                    sol.err_est_m
                } else {
                    sol.err_report_m(prior_scale2)
                };
                if !three && sol.residuals_s.len() == rx_ids.len() {
                    // A fit of 3 unknowns leaves (n − 3)/n of the noise in
                    // the residuals.
                    let unabsorbed = (n - 3.0) / n;
                    for (i, &rx) in rx_ids.iter().enumerate() {
                        let z2 = (sol.residuals_s[i] / obs[i].err_s).powi(2) / unabsorbed;
                        let b = &mut self.rx_bias[rx];
                        b.excess_var += 0.02 * (z2.min(100.0) - 1.0 - b.excess_var);
                    }
                }
                // Covariance error ceiling + accuracy-scaled output rate:
                // bad fixes only pass after proportionally more silence.
                if sol.err_est_m > Self::MAX_ERR_M {
                    self.funnel(is_df17_group, three).err_ceiling += 1;
                    return;
                }
                let elapsed = now_scaled - track.last_time_scaled;
                if track.last_pos.is_some()
                    && elapsed / 20.0 < sol.err_est_m / Self::THROTTLE_SCALE_M
                {
                    self.funnel(is_df17_group, three).throttle += 1;
                    return;
                }
                if gate
                    .as_ref()
                    .is_some_and(|g| !self.four_rx_consistent(g, &sol))
                {
                    self.funnel(is_df17_group, three).track_gate += 1;
                    return;
                }
                // Speed continuity: a fix that implies > 400 m/s against a
                // recent accepted fix is a ghost (the diffuse real-data
                // tail). Five consecutive rejections reset the track, so the
                // gate cannot suppress a correct stream behind one bad early
                // fix.
                if let Some(last) = track.last_pos {
                    if elapsed < 30.0
                        && elapsed > 0.05
                        && sol.pos.haversine_m(&last) / elapsed > 400.0
                    {
                        let t = self.tracks.get_mut(&icao).expect("entry above");
                        t.speed_rejects += 1;
                        if t.speed_rejects >= 5 {
                            t.last_pos = None;
                            t.speed_rejects = 0;
                            // The published fixes the track was built on go
                            // too: the stream disagrees with them, and the
                            // next fix starts the track again.
                            if let Some(a) = self.ac_log.get_mut(&icao) {
                                a.fixes.clear();
                            }
                        }
                        self.funnel(is_df17_group, three).speed += 1;
                        return;
                    }
                }
                // A quarantined receiver keeps training against fixes made
                // without it, so a recovered sensor re-admits itself. Only
                // tight fixes: their own position error (≤ 150 m, 0.5 µs)
                // must stay well under the 1.5 µs quarantine line.
                if rx_ids.len() >= 5 && sol.err_est_m < 150.0 {
                    let tx = Geodetic { alt_m, ..sol.pos }.to_ecef();
                    for &(rx, t) in &benched {
                        let b = &mut self.rx_bias[rx];
                        let r =
                            sol.t_tx + dist(&tx, &self.receivers[rx].ecef) / C_MPS - (t + b.bias_s);
                        b.bias_s += 0.02 * r;
                        b.mad_s += 0.02 * ((r - b.bias_s).abs() - b.mad_s);
                    }
                }
                // DF17 (self-truth) fixes are scored against the aircraft's
                // own broadcast position and stay out of results.csv/SBS, so
                // the bench comparison stays like-for-like. Receiver biases
                // still learn from them: ADS-B traffic is abundant.
                if is_df17_group {
                    if sol.err_est_m > Self::MAX_ERR_M {
                        return; // same ceiling as published fixes
                    }
                    if sol.residuals_s.len() == rx_ids.len()
                        && rx_ids.len() >= 5
                        && sol.err_est_m < 500.0
                    {
                        for (i, &rxi) in rx_ids.iter().enumerate() {
                            let b = &mut self.rx_bias[rxi];
                            let k = if b.n < 50 { 0.10 } else { 0.02 };
                            let r = sol.residuals_s[i];
                            b.bias_s += k * r;
                            b.n += 1;
                        }
                    }
                    self.funnel(true, three).accepted += 1;
                    if let Some(claimed) = claimed {
                        let err = sol.pos.haversine_m(&claimed);
                        self.emit(crate::shard::OutMsg::SelfTruth(format!(
                            "{:.3},{},{:.1},{:.1},{}\n",
                            stamp,
                            icao.to_hex(),
                            err,
                            err_report_m,
                            obs.len()
                        )));
                    }
                    return;
                }
                // Learn per-receiver bias only from well-observed, full-set
                // solves (residual order matches rx_ids) with a slow EMA: it
                // must absorb the receiver's systematic error, not the
                // geometry of any single fix.
                if sol.residuals_s.len() == rx_ids.len()
                    && rx_ids.len() >= 5
                    && sol.err_est_m < 500.0
                {
                    for (i, &rx) in rx_ids.iter().enumerate() {
                        let b = &mut self.rx_bias[rx];
                        let k = if b.n < 50 { 0.10 } else { 0.02 };
                        let r = sol.residuals_s[i];
                        b.bias_s += k * r;
                        b.mad_s += k * ((r - b.bias_s).abs() - b.mad_s);
                        b.n += 1;
                    }
                }
                let t = self.tracks.get_mut(&icao).expect("entry above");
                t.last_pos = Some(sol.pos);
                t.last_time_scaled = now_scaled;
                if !three {
                    t.last_attempt_scaled = now_scaled; // an accepted fix is an attempt
                    t.last_full_time_scaled = now_scaled;
                }
                t.speed_rejects = 0;
                {
                    let a = self.ac_log.entry(icao).or_default();
                    a.fixes.push_back(Fix {
                        t: now_scaled,
                        stamp,
                        pos: sol.pos,
                        err_m: fix_err_m(&sol),
                    });
                    while a.fixes.len() > 2 && now_scaled - a.fixes[0].t > VEL_WINDOW_S {
                        a.fixes.pop_front();
                    }
                }
                // The track with this fix in it: speed and track over the
                // ground for the outputs, and the test a low-confidence fix
                // has to pass. A 4-receiver fix with no established track
                // has nothing to vouch for it (the first fix of a track is
                // not gated by anything); held back, it still builds the
                // track, so the fixes after it are published as soon as
                // they line up. mlat-server's filtered output holds the
                // same class of fix (no spare measurement, no valid filter).
                let motion = self.track_motion(icao);
                // A three-receiver fix is held whatever --hold-back says:
                // nothing but the track can vouch for it.
                if (three || (self.hold_back && obs.len() <= HOLD_MAX_RECEIVERS))
                    && motion.is_none()
                {
                    self.funnel(false, three).held += 1;
                    return;
                }
                let motion = motion.filter(|m| m.sigma_v_mps <= VEL_MAX_SIGMA_MPS);
                self.funnel(false, three).accepted += 1;
                let vrate_fpm = self.vertical_rate_fpm(icao, now_scaled);
                {
                    let a = self.ac_log.entry(icao).or_default();
                    a.results += 1;
                    a.results_tracked += u64::from(motion.is_some());
                }
                let err_m = err_report_m;
                let vrate_col = vrate_fpm.map(|v| format!("{v:.0}")).unwrap_or_default();
                // mlat-server's CSV columns; with a track, its Kalman
                // layout: the fitted position, altitude, heading, speed
                // (kt), vertical rate and the fitted position's error.
                let tail = match &motion {
                    Some(m) => format!(
                        "{:.5},{:.5},{},{:.0},{:.0},{},{:.0}",
                        m.pos.lat_deg,
                        m.pos.lon_deg,
                        alt_ft,
                        m.track_deg,
                        m.gs_mps / KT_MPS,
                        vrate_col,
                        m.sigma_m
                    ),
                    None => vrate_col.clone(),
                };
                let row = format!(
                    "{:.3},{},,,{:.5},{:.5},{},{:.1},{},{},\"{}\",{},{}\n",
                    stamp,
                    icao.to_hex(),
                    sol.pos.lat_deg,
                    sol.pos.lon_deg,
                    alt_ft,
                    err_m,
                    obs.len(),
                    obs.len(),
                    users.join(","),
                    obs.len().saturating_sub(4),
                    tail,
                );
                // Smoothed twin (experimental): same columns, filtered position.
                let filtered_line = if self.emit_filtered {
                    let sm = match self.filters.get_mut(&icao) {
                        Some(f) => f.update(sol.pos, stamp, sol.err_est_m),
                        None => {
                            self.filters.insert(icao, TrackFilter::new(sol.pos, stamp));
                            sol.pos
                        }
                    };
                    Some(format!(
                        "{:.3},{},,,{:.5},{:.5},{},{:.1},{},{},\"{}\",{},\n",
                        stamp,
                        icao.to_hex(),
                        sm.lat_deg,
                        sm.lon_deg,
                        alt_ft,
                        err_m,
                        obs.len(),
                        obs.len(),
                        users.join(","),
                        obs.len().saturating_sub(4),
                    ))
                } else {
                    None
                };
                // Fan out via the output task: CSV, SBS (readsb ingest) and
                // result messages (mlat-client "old" format, field-for-field
                // mlat-server's report_mlat_position_old).
                let sbs_line = sbs_line(icao, stamp, alt_ft, &sol.pos, motion.as_ref(), vrate_fpm);
                // Result messages: the "old" format, plus the optional
                // velocity keys mlat-client reads in either format (nsvel
                // and ewvel in knots, vrate in ft/min) and turns into the
                // speed and track of its own SBS and Beast outputs.
                let mut velocity = String::new();
                if let Some(m) = &motion {
                    velocity.push_str(&format!(
                        ",\"nsvel\":{:.1},\"ewvel\":{:.1}",
                        m.vn_mps / KT_MPS,
                        m.ve_mps / KT_MPS
                    ));
                }
                if let Some(v) = vrate_fpm {
                    velocity.push_str(&format!(",\"vrate\":{v:.0}"));
                }
                let result_line = format!(
                    "{{\"result\":{{\"@\":{stamp:.3},\"addr\":\"{}\",\"lat\":{:.5},\"lon\":{:.5},\"alt\":{alt_ft},\"callsign\":null,\"squawk\":null,\"hdop\":0.0,\"vdop\":0.0,\"tdop\":0.0,\"gdop\":0.0,\"nstations\":{}{velocity}}}}}\n",
                    icao.to_hex(),
                    sol.pos.lat_deg,
                    sol.pos.lon_deg,
                    obs.len()
                );
                self.emit(crate::shard::OutMsg::Fix(crate::shard::OutRow {
                    shard: self.shard_id,
                    lat: sol.pos.lat_deg,
                    lon: sol.pos.lon_deg,
                    icao,
                    stamp,
                    csv_line: row,
                    filtered_line,
                    published: Published {
                        sbs_line,
                        result_line,
                        recipients: self.recipients(members, &sol.pos),
                    },
                }));
            }
            Err(Some(why)) => {
                let f = self.funnel(is_df17_group, three);
                match why {
                    solve::Fail::Residual => f.residual += 1,
                    solve::Fail::Singular => f.singular += 1,
                    solve::Fail::Ambiguous => f.ambiguous += 1,
                }
            }
            // solve_three counted its own reason.
            Err(None) => {}
        }
    }
}

impl State {
    /// sync.json in mlat-server's shape, so existing monitoring tools work
    /// unchanged: {user: {peers: {peer: [count, .., ppm, ..]}}}.
    pub fn sync_json(&self) -> serde_json::Value {
        let mut top = serde_json::Map::new();
        for (i, r) in self.receivers.iter().enumerate() {
            if !self.alive[i] {
                continue;
            }
            let mut peers = serde_json::Map::new();
            for ((a, b), pm) in &self.pairs {
                if *a == i {
                    let (n, ppm) = pm.status();
                    peers.insert(
                        self.receivers[*b].user.clone(),
                        serde_json::json!([n, 0.1, ppm, 0, 0, 0.0, 0, 0]),
                    );
                }
            }
            let (lat, lon) = match self.rx_log[i].map_pos {
                Some((a, b)) => (serde_json::json!(a), serde_json::json!(b)),
                None => (serde_json::Value::Null, serde_json::Value::Null),
            };
            top.insert(
                r.user.clone(),
                serde_json::json!({
                    "peers": serde_json::Value::Object(peers),
                    "bad_syncs": self.bad_syncs(i),
                    "lat": lat,
                    "lon": lon,
                }),
            );
        }
        serde_json::Value::Object(top)
    }

    /// mlat-server's bad_syncs score for a receiver, on its 0..6 scale.
    /// mlatd has one verdict, the bias quarantine; it maps to the score
    /// the stats push already reports (bad_sync_timeout 60 = 0.4 × 150).
    fn bad_syncs(&self, rx: usize) -> f64 {
        let b = self.rx_bias[rx];
        if b.n >= QUARANTINE_MIN_N && b.mad_s > QUARANTINE_MAD_S {
            0.4
        } else {
            0.0
        }
    }

    /// clients.json and aircraft.json in mlat-server's shape (its
    /// coordinator._write_state), for this shard. Called once per export
    /// period: it decays the per-aircraft sync counters, resets the
    /// per-receiver message counters, and expires stale entries, as the
    /// original does on its 15 s loop.
    pub fn state_json(&mut self) -> (serde_json::Value, serde_json::Value) {
        let now = self.scaled_now();
        self.expire_at(now);

        let mut clients = serde_json::Map::new();
        for (i, r) in self.receivers.iter().enumerate() {
            if !self.alive[i] {
                continue;
            }
            let bad_syncs = self.bad_syncs(i);
            let log = &mut self.rx_log[i];
            let peers: Vec<usize> = self
                .pairs
                .keys()
                .filter(|(a, b)| *a == i && self.alive[*b])
                .map(|(_, b)| *b)
                .collect();
            let bad_peers: Vec<&str> = peers
                .iter()
                .filter(|&&b| {
                    let bb = self.rx_bias[b];
                    bb.n >= QUARANTINE_MIN_N && bb.mad_s > QUARANTINE_MAD_S
                })
                .map(|&b| self.receivers[b].user.as_str())
                .collect();
            let (acc, rej) = self.rx_sync[i];
            let outlier_percent = if acc + rej > 0.0 {
                100.0 * rej / (acc + rej)
            } else {
                0.0
            };
            let mut sync_interest: Vec<String> = log.sync.keys().map(|k| k.to_hex()).collect();
            let mut mlat_interest: Vec<String> = log.mlat.keys().map(|k| k.to_hex()).collect();
            sync_interest.sort();
            mlat_interest.sort();
            clients.insert(
                r.user.clone(),
                serde_json::json!({
                    "user": r.user,
                    "uid": r.uid,
                    "uuid": r.uuid,
                    "coords": format!("{:.6},{:.6}", r.geo.lat_deg, r.geo.lon_deg),
                    "lat": r.geo.lat_deg,
                    "lon": r.geo.lon_deg,
                    "alt": r.geo.alt_m,
                    "privacy": r.privacy,
                    "connection": r.connection_info,
                    "source_ip": r.source_ip,
                    "source_port": r.source_port,
                    "message_rate": (log.msgs as f64 / 15.0).round() as u64,
                    "peer_count": peers.len(),
                    "bad_sync_timeout": (bad_syncs * 150.0).round() as u64,
                    "outlier_percent": (outlier_percent * 10.0).round() / 10.0,
                    "bad_peer_list": format!("{bad_peers:?}"),
                    "sync_interest": sync_interest,
                    "mlat_interest": mlat_interest,
                }),
            );
            log.msgs = 0;
        }

        let mut aircraft = serde_json::Map::new();
        // Heading and speed come from the fitted track when there is one
        // (what the SBS output carries), else from the last two fixes.
        let motions: HashMap<Icao, Motion> = self
            .ac_log
            .keys()
            .filter_map(|icao| {
                self.track_motion(*icao)
                    .filter(|m| m.sigma_v_mps <= VEL_MAX_SIGMA_MPS)
                    .map(|m| (*icao, m))
            })
            .collect();
        let receivers = &self.receivers;
        for (icao, a) in self.ac_log.iter_mut() {
            let elapsed_seen = ((now - a.seen) * 10.0).round() / 10.0;
            let sync_count = (a.sync_good + a.sync_bad).round();
            let sync_bad_percent = (1000.0 * a.sync_bad / (sync_count + 0.01)).round() / 10.0;
            a.sync_good *= 0.8;
            a.sync_bad *= 0.8;
            let tracking: std::collections::BTreeSet<usize> =
                a.rx_mlat.keys().chain(a.rx_sync.keys()).copied().collect();
            let mut s = serde_json::json!({
                "icao": icao.to_hex().to_uppercase(),
                "elapsed_seen": elapsed_seen,
                "interesting": u8::from(!a.rx_mlat.is_empty()),
                "allow_mlat": 1,
                "tracking": tracking.len(),
                "sync_interest": a.rx_sync.len(),
                "mlat_interest": a.rx_mlat.len(),
                "adsb_seen": a.rx_sync.len(),
                "mlat_message_count": a.mlat_msgs,
                "mlat_result_count": a.results,
                "mlat_kalman_count": a.results_tracked,
                "sync_count_1min": sync_count,
                "sync_bad_percent": sync_bad_percent,
            });
            let o = s.as_object_mut().expect("object literal");
            if let Some(&Fix { t, pos, .. }) = a.fixes.back() {
                o.insert(
                    "last_result".into(),
                    serde_json::json!(((now - t) * 10.0).round() / 10.0),
                );
                o.insert(
                    "lat".into(),
                    serde_json::json!((pos.lat_deg * 1e4).round() / 1e4),
                );
                o.insert(
                    "lon".into(),
                    serde_json::json!((pos.lon_deg * 1e4).round() / 1e4),
                );
                if let Some(alt) = self.alts_ft.get(icao) {
                    o.insert("alt".into(), serde_json::json!(alt));
                }
                if let Some(m) = motions.get(icao) {
                    o.insert("heading".into(), serde_json::json!(m.track_deg.round()));
                    o.insert(
                        "speed".into(),
                        serde_json::json!((m.gs_mps / KT_MPS).round()),
                    );
                } else if let Some(&Fix {
                    t: tp, pos: prev, ..
                }) = a.fixes.len().checked_sub(2).and_then(|i| a.fixes.get(i))
                {
                    let dt = t - tp;
                    if dt > 0.0 && dt < 120.0 {
                        let d = prev.haversine_m(&pos);
                        let speed_kt = d / dt / 0.514_444;
                        o.insert(
                            "heading".into(),
                            serde_json::json!(bearing_deg(&prev, &pos).round()),
                        );
                        o.insert("speed".into(), serde_json::json!(speed_kt.round()));
                    }
                }
            }
            if elapsed_seen > 600.0 {
                let uids: Vec<u64> = tracking.iter().map(|rx| receivers[*rx].uid).collect();
                o.insert("tracking_receivers".into(), serde_json::json!(uids));
            }
            aircraft.insert(icao.to_hex().to_uppercase(), s);
        }
        (
            serde_json::Value::Object(clients),
            serde_json::Value::Object(aircraft),
        )
    }
}

const KT_MPS: f64 = 0.514_444;

/// The straight line through `window` (oldest first, `last` its newest
/// fix), as the motion at `last`; None when the fixes are not a track
/// (see State::track_motion).
fn motion_fit(window: &[&Fix], last: &Fix) -> Option<Motion> {
    if window.len() < VEL_MIN_FIXES || last.stamp - window[0].stamp < FIT_MIN_SPAN_S {
        return None;
    }
    // Local east/north metres around the newest fix, longitude the short
    // way round.
    let m_lat = 111_320.0;
    let m_lon = m_lat * last.pos.lat_deg.to_radians().cos().max(0.05);
    let local = |p: &Geodetic| {
        let dlon = (p.lon_deg - last.pos.lon_deg + 540.0).rem_euclid(360.0) - 180.0;
        (dlon * m_lon, (p.lat_deg - last.pos.lat_deg) * m_lat)
    };
    // Weights 1/σ², σ floored: an estimate resting on one spare equation
    // can come out near zero.
    let w = |f: &Fix| 1.0 / f.err_m.max(50.0).powi(2);
    let sw: f64 = window.iter().map(|f| w(f)).sum();
    let t_mid = window.iter().map(|f| w(f) * f.stamp).sum::<f64>() / sw;
    let sxx: f64 = window
        .iter()
        .map(|f| w(f) * (f.stamp - t_mid).powi(2))
        .sum();
    if sxx <= 0.0 {
        return None;
    }
    let (mut e_mid, mut n_mid, mut ve, mut vn) = (0.0, 0.0, 0.0, 0.0);
    for f in window {
        let (e, n) = local(&f.pos);
        e_mid += w(f) * e / sw;
        n_mid += w(f) * n / sw;
        ve += w(f) * (f.stamp - t_mid) * e / sxx;
        vn += w(f) * (f.stamp - t_mid) * n / sxx;
    }
    let gs = ve.hypot(vn);
    let sigma_v = (1.0 / sxx).sqrt();
    if gs > MAX_SPEED_MPS || sigma_v > TRACK_MAX_SIGMA_MPS {
        return None;
    }
    // Misfit: weighted rms distance of the fixes from the line, in units
    // of their errors, over the 2(n − 2) spare coordinates.
    let chi2: f64 = window
        .iter()
        .map(|f| {
            let (e, n) = local(&f.pos);
            let dt = f.stamp - t_mid;
            w(f) * ((e - e_mid - ve * dt).powi(2) + (n - n_mid - vn * dt).powi(2))
        })
        .sum();
    if (chi2 / (2.0 * (window.len() as f64 - 2.0))).sqrt() > VEL_MAX_MISFIT {
        return None;
    }
    let tau = last.stamp - t_mid;
    Some(Motion {
        gs_mps: gs,
        track_deg: (ve.atan2(vn).to_degrees() + 360.0) % 360.0,
        vn_mps: vn,
        ve_mps: ve,
        pos: Geodetic {
            lat_deg: last.pos.lat_deg + (n_mid + vn * tau) / m_lat,
            lon_deg: (last.pos.lon_deg + (e_mid + ve * tau) / m_lon + 540.0).rem_euclid(360.0)
                - 180.0,
            alt_m: last.pos.alt_m,
        },
        sigma_m: (1.0 / sw + tau * tau / sxx).sqrt(),
        sigma_v_mps: sigma_v,
    })
}
/// One BaseStation MSG,3 line for a fix, in the layout mlat-server writes
/// and readsb reads (`sbs_in_mlat`): field 12 altitude (ft), 13 ground
/// speed (kt), 14 track (degrees), 15 and 16 latitude and longitude, 17
/// vertical rate (ft/min). Speed, track and vertical rate are whole
/// numbers, as mlat-server writes them, and empty until the track knows
/// them.
fn sbs_line(
    icao: Icao,
    stamp: f64,
    alt_ft: i32,
    pos: &Geodetic,
    motion: Option<&Motion>,
    vrate_fpm: Option<f64>,
) -> String {
    let (d, tm) = sbs_datetime(stamp);
    let (gs, trk) = match motion {
        // Track 360 is 0: a rounded 359.6 must not leave the field's range.
        Some(m) => (
            format!("{:.0}", m.gs_mps / KT_MPS),
            format!("{:.0}", m.track_deg.round() % 360.0),
        ),
        None => (String::new(), String::new()),
    };
    let vr = vrate_fpm.map(|v| format!("{v:.0}")).unwrap_or_default();
    format!(
        "MSG,3,1,1,{},1,{d},{tm},{d},{tm},,{alt_ft},{gs},{trk},{:.5},{:.5},{vr},,,,,0\r\n",
        icao.to_hex().to_uppercase(),
        pos.lat_deg,
        pos.lon_deg,
    )
}

/// mlat-server's map-position fudge: None under privacy; else snapped to a
/// 1/20° grid with an offset inside the cell. The offset is a hash of the
/// user name, not a random draw, so the fudged point survives restarts.
fn map_position(info: &ReceiverInfo) -> Option<(f64, f64)> {
    if info.privacy {
        return None;
    }
    let precision = 20.0;
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in info.user.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let unit = |x: u64| (x % 10_000) as f64 / 10_000.0;
    let off_x = -1.0 / precision + unit(h) / precision;
    let off_y = -1.0 / precision + unit(h >> 20) / precision;
    let snap = |v: f64, off: f64| ((v * precision).round() / precision + off) * 100.0;
    Some((
        snap(info.geo.lat_deg, off_x).round() / 100.0,
        snap(info.geo.lon_deg, off_y).round() / 100.0,
    ))
}

/// Initial bearing from a to b, degrees 0..360.
fn bearing_deg(a: &Geodetic, b: &Geodetic) -> f64 {
    let (la1, la2) = (a.lat_deg.to_radians(), b.lat_deg.to_radians());
    let dlon = (b.lon_deg - a.lon_deg).to_radians();
    let y = dlon.sin() * la2.cos();
    let x = la1.cos() * la2.sin() - la1.sin() * la2.cos() * dlon.cos();
    (y.atan2(x).to_degrees() + 360.0) % 360.0
}

/// SBS rows carry date/time strings; emit UTC derived from the unix stamp.
fn sbs_datetime(unix: f64) -> (String, String) {
    let secs = unix as i64;
    let days = secs / 86400;
    let (mut y, mut rem) = (1970i64, days);
    loop {
        let len = if (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 {
            366
        } else {
            365
        };
        if rem < len {
            break;
        }
        rem -= len;
        y += 1;
    }
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let ml = [
        31,
        if leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let mut m = 0usize;
    while rem >= ml[m] {
        rem -= ml[m];
        m += 1;
    }
    let tod = secs.rem_euclid(86400);
    let frac = ((unix - secs as f64) * 1000.0) as i64;
    (
        format!("{y:04}/{:02}/{:02}", m + 1, rem + 1),
        format!(
            "{:02}:{:02}:{:02}.{frac:03}",
            tod / 3600,
            (tod / 60) % 60,
            tod % 60
        ),
    )
}

fn dist(a: &Ecef, b: &Ecef) -> f64 {
    ((a.x - b.x).powi(2) + (a.y - b.y).powi(2) + (a.z - b.z).powi(2)).sqrt()
}

#[cfg(test)]
mod tests {
    impl State {
        /// add_receiver for a name nobody holds live (rx_info's
        /// connections have never read, so they never are).
        fn add(&mut self, info: ReceiverInfo) -> RxRef {
            self.add_receiver(info).expect("a free name")
        }
    }

    use super::*;

    fn rx_info(user: &str) -> ReceiverInfo {
        let geo = Geodetic {
            lat_deg: 47.0,
            lon_deg: -1.5,
            alt_m: 40.0,
        };
        ReceiverInfo {
            user: user.into(),
            uid: 0,
            uuid: None,
            privacy: false,
            connection_info: String::new(),
            source_ip: "127.0.0.1".into(),
            source_port: 0,
            ecef: geo.to_ecef(),
            geo,
            freq_hz: 12e6,
            gps: false,
            jitter_s: 150e-9,
            last_read: Arc::new(AtomicU64::new(f64::NEG_INFINITY.to_bits())),
        }
    }

    fn state() -> State {
        State::new(0, 1.0, false, false, (0.0, Instant::now()))
    }

    #[test]
    fn slots_are_reused_after_removal() {
        let mut s = state();
        let a = s.add(rx_info("a"));
        let b = s.add(rx_info("b"));
        assert_eq!((a.idx, b.idx), (0, 1));
        s.remove_receiver(a);
        assert_eq!(s.live_receivers(), 1);
        let c = s.add(rx_info("c"));
        assert_eq!(c.idx, a.idx, "freed slot is reused");
        assert_ne!(c.gen, a.gen, "reuse bumps the generation");
        assert_eq!(s.receivers.len(), 2, "no growth on reconnect churn");
    }

    #[test]
    fn same_user_reconnect_replaces_the_old_slot() {
        let mut s = state();
        let a = s.add(rx_info("stn"));
        let b = s.add(rx_info("stn"));
        assert_eq!(s.live_receivers(), 1);
        assert_eq!(b.idx, a.idx, "same user takes the same slot back");
        assert_ne!(b.gen, a.gen);
        // The zombie connection's teardown must not free the new slot.
        s.remove_receiver(a);
        assert_eq!(s.live_receivers(), 1);
    }

    #[test]
    fn stale_generation_messages_are_ignored() {
        let mut s = state();
        let a = s.add(rx_info("a"));
        s.remove_receiver(a);
        let b = s.add(rx_info("b"));
        assert_eq!(b.idx, a.idx);
        s.clock_reset(a, None); // stale; must not touch b's pairs
        s.on_mlat(a, 1000.0, "20000f1f10ce93", 0.0);
        s.sweep(std::time::Duration::from_secs(0));
        assert_eq!(s.counters.mlat.accepted + s.counters.mlat.rejected(), 0);
        let json = s.sync_json();
        let keys: Vec<&String> = json.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["b"], "sync.json lists only live receivers");
        let _ = b;
    }

    #[test]
    fn state_json_reports_clients_and_aircraft_in_mlat_server_shape() {
        let mut s = state();
        let mut a_info = rx_info("alice");
        a_info.uid = 7;
        a_info.uuid = Some("u-a".into());
        let a = s.add(a_info);
        let _b = s.add(rx_info("bob"));
        // A DF11 all-call from 3c6444, heard by alice only.
        s.on_mlat(a, 1000.0, "5d3c6444aabbcc", s.scaled_now());
        let (clients, aircraft) = s.state_json();
        let alice = &clients["alice"];
        assert_eq!(alice["uid"], 7);
        assert_eq!(alice["uuid"], "u-a");
        assert_eq!(alice["coords"], "47.000000,-1.500000");
        assert_eq!(alice["message_rate"], 0); // 1 message / 15 s rounds down
        assert_eq!(alice["mlat_interest"], serde_json::json!(["3c6444"]));
        assert_eq!(alice["sync_interest"], serde_json::json!([]));
        assert_eq!(alice["bad_sync_timeout"], 0);
        assert!(clients["bob"]["mlat_interest"]
            .as_array()
            .unwrap()
            .is_empty());
        let ac = &aircraft["3C6444"];
        assert_eq!(ac["icao"], "3C6444");
        assert_eq!(ac["tracking"], 1);
        assert_eq!(ac["mlat_interest"], 1);
        assert_eq!(ac["interesting"], 1);
        assert_eq!(ac["mlat_message_count"], 1);
        assert_eq!(ac["mlat_result_count"], 0);
        assert!(ac.get("lat").is_none(), "no fix yet, no position");
        assert!(ac.get("tracking_receivers").is_none(), "fresh aircraft");
    }

    #[test]
    fn expiry_empties_every_per_aircraft_map() {
        let mut s = state();
        let rx = s.add(rx_info("a"));
        let now = s.scaled_now();
        s.on_mlat(rx, 1000.0, "5d3c6444aabbcc", now);
        let icao = *s.ac_log.keys().next().expect("logged");
        s.alts_ft.insert(icao, 35_000);
        s.tracks.entry(icao).or_default();
        let pos = rx_info("a").geo;
        s.filters.insert(icao, TrackFilter::new(pos, now));

        s.expire_at(now + INTEREST_S - 1.0);
        assert!(
            s.rx_log[rx.idx].mlat.contains_key(&icao),
            "interest under INTEREST_S"
        );

        s.expire_at(now + AC_EXPIRE_S - 1.0);
        assert_eq!(s.ac_log.len(), 1, "still fresh");
        assert!(s.alts_ft.contains_key(&icao) && s.tracks.contains_key(&icao));
        assert!(
            s.rx_log[rx.idx].mlat.is_empty(),
            "interest gone before the aircraft"
        );

        s.expire_at(now + AC_EXPIRE_S);
        assert!(s.ac_log.is_empty());
        assert!(s.alts_ft.is_empty());
        assert!(s.tracks.is_empty() && s.filters.is_empty());
        assert!(s.rx_log[rx.idx].mlat.is_empty());
    }

    #[test]
    fn results_go_to_the_receivers_that_heard_the_message() {
        let mut s = state();
        let mut refs = Vec::new();
        for (i, u) in ["a", "b", "c", "d", "far", "atlanta"].iter().enumerate() {
            let mut info = rx_info(u);
            info.uid = 100 + i as u64;
            if *u == "atlanta" {
                info.geo = Geodetic {
                    lat_deg: 33.75,
                    lon_deg: -84.39,
                    alt_m: 300.0,
                };
                info.ecef = info.geo.to_ecef();
            }
            refs.push(s.add(info));
        }
        // a..d hear one DF11; "far" hears nothing; "atlanta" hears another
        // aircraft that sent the same frame (a collision across the ocean).
        let now = s.scaled_now();
        for r in refs[..4].iter().chain(&refs[5..]) {
            s.on_mlat(*r, 1000.0, "5d3c6444aabbcc", now);
        }
        s.remove_receiver(refs[3]); // gone before the solve
        let g = &s.groups["5d3c6444aabbcc"];
        let mut members: Vec<usize> = g.entries.iter().map(|e| e.0).collect();
        members.dedup();
        let fix = Geodetic {
            lat_deg: 47.3,
            lon_deg: -1.2,
            alt_m: 10_000.0,
        };
        let p = Published {
            sbs_line: String::new(),
            result_line: String::new(),
            recipients: s.recipients(&members, &fix),
        };
        assert!(p.is_for(100) && p.is_for(101) && p.is_for(102));
        assert!(!p.is_for(103), "disconnected receiver");
        assert!(!p.is_for(104), "a receiver that did not hear it");
        assert!(!p.is_for(105), "same frame, another continent");
    }

    #[test]
    fn sync_json_carries_bad_syncs_and_fudged_position() {
        let mut s = state();
        s.add(rx_info("alice"));
        let mut p = rx_info("private");
        p.privacy = true;
        s.add(p);
        let j = s.sync_json();
        assert_eq!(j["alice"]["bad_syncs"], 0.0);
        let lat = j["alice"]["lat"].as_f64().unwrap();
        let lon = j["alice"]["lon"].as_f64().unwrap();
        assert!(
            (lat - 47.0).abs() <= 0.06 && (lon + 1.5).abs() <= 0.06,
            "{lat} {lon}"
        );
        assert!(j["private"]["lat"].is_null() && j["private"]["lon"].is_null());
        // Deterministic: the same user fudges to the same point every time.
        assert_eq!(
            map_position(&rx_info("alice")),
            map_position(&rx_info("alice"))
        );
    }

    /// An eastbound airliner (230 m/s at 55° N) with two published fixes
    /// 5 s apart; the next 4-receiver fix comes 5 s after the last.
    fn four_rx_track(fixes: usize) -> (State, Icao) {
        let mut st = state();
        let icao = Icao(0x4CAD2A);
        let a = st.ac_log.entry(icao).or_default();
        let at = |t: f64| Geodetic {
            lat_deg: 55.0,
            lon_deg: 15.0 + 0.003602 * (t - 100.0),
            alt_m: 10_973.0,
        };
        for t in [100.0, 105.0].into_iter().skip(2 - fixes) {
            a.fixes.push_back(Fix {
                t,
                stamp: t,
                pos: at(t),
                err_m: 150.0,
            });
        }
        (st, icao)
    }

    fn gate_passes(st: &State, icao: Icao, fix: &solve::Solution, now: f64) -> bool {
        let pred = st
            .track_prediction(icao, fix.pos.alt_m, now)
            .expect("a live track");
        st.four_rx_consistent(&pred, fix)
    }

    fn fix_at(lat_deg: f64, lon_deg: f64, err_est_m: f64) -> solve::Solution {
        solve::Solution {
            pos: Geodetic {
                lat_deg,
                lon_deg,
                alt_m: 10_973.0,
            },
            rms_s: 0.2e-6,
            err_est_m,
            chi2: 1.0,
            dof: 1.0,
            err_geom_m: 0.0,
            iterations: 4,
            t_tx: 0.0,
            residuals_s: vec![],
        }
    }

    #[test]
    fn a_four_receiver_fix_on_the_track_is_published() {
        let (st, icao) = four_rx_track(2);
        // truth at t=110 is lon 15.03602; 200 m off it to the north
        let fix = fix_at(55.0 + 200.0 / 111_320.0, 15.03602, 150.0);
        assert!(gate_passes(&st, icao, &fix, 110.0));
    }

    #[test]
    fn a_four_receiver_fix_in_a_gentle_turn_is_published() {
        let (st, icao) = four_rx_track(2);
        // 700 m off the straight line 5 s after the last fix
        let fix = fix_at(55.0 + 700.0 / 111_320.0, 15.03602, 150.0);
        assert!(gate_passes(&st, icao, &fix, 110.0));
    }

    #[test]
    fn a_four_receiver_ghost_off_the_track_is_refused() {
        let (st, icao) = four_rx_track(2);
        let fix = fix_at(55.0 + 3_000.0 / 111_320.0, 15.03602, 150.0);
        assert!(!gate_passes(&st, icao, &fix, 110.0));
    }

    #[test]
    fn a_four_receiver_fix_without_a_track_starts_one() {
        let (st, icao) = four_rx_track(0);
        assert!(st.track_prediction(icao, 10_973.0, 110.0).is_none());
    }

    #[test]
    fn a_four_receiver_fix_after_one_fix_only_has_to_be_reachable() {
        let (st, icao) = four_rx_track(1);
        // 5 s after the fix at 15.01801: 1.2 km on is reachable, 4 km is not.
        let near = fix_at(55.0, 15.01801 + 1_200.0 / 63_850.0, 150.0);
        let far = fix_at(55.0, 15.01801 + 4_000.0 / 63_850.0, 150.0);
        assert!(gate_passes(&st, icao, &near, 110.0));
        assert!(!gate_passes(&st, icao, &far, 110.0));
    }

    /// The 20-30 s stall: two fixes 0.5 s apart gave 0.4.6/0.4.7 no
    /// velocity, and every 4-receiver fix after them was refused until the
    /// track starved 30 s.
    #[test]
    fn fixes_close_together_do_not_lock_the_track() {
        let mut st = state();
        let icao = Icao(0x33FFDB);
        let a = st.ac_log.entry(icao).or_default();
        for t in [100.0, 100.5] {
            a.fixes.push_back(Fix {
                t,
                stamp: t,
                pos: Geodetic {
                    lat_deg: 43.0,
                    lon_deg: 12.0 + 120.0 * (t - 100.0) / 81_400.0,
                    alt_m: 4_572.0,
                },
                err_m: 40.0,
            });
        }
        let next = solve::Solution {
            pos: Geodetic {
                lat_deg: 43.0,
                lon_deg: 12.0 + 120.0 * 3.0 / 81_400.0,
                alt_m: 4_572.0,
            },
            ..fix_at(0.0, 0.0, 40.0)
        };
        assert!(gate_passes(&st, icao, &next, 103.0));
    }

    /// A refused fix widens the next gate: the forecast reaches further
    /// past the fixes, and the prediction interval grows with it.
    #[test]
    fn the_gate_widens_while_fixes_are_refused() {
        let (st, icao) = four_rx_track(2);
        let width = |now: f64| {
            let p = st.track_prediction(icao, 10_973.0, now).unwrap();
            3.0 * p.sigma_m + p.reach_m
        };
        assert!(width(106.0) < width(110.0) && width(110.0) < width(120.0));
    }

    /// A 4-receiver-only aircraft at 40 messages/s, turning, with timing
    /// noise and multipath, on a square and on a ridge of receivers: the
    /// track is never left without a fix for long, and ghosts stay out.
    #[test]
    fn a_four_receiver_aircraft_is_never_starved() {
        let square = [(43.2, 12.3), (43.2, 13.1), (42.6, 12.3), (42.6, 13.1)];
        let ridge = [
            (43.20, 12.40),
            (42.90, 12.80),
            (42.55, 13.20),
            (42.95, 12.55),
        ];
        for spots in [&square, &ridge] {
            for noise_s in [100e-9, 300e-9] {
                let (gaps, errs) = fly_four_rx(spots, noise_s, 7919);
                let worst = gaps.iter().copied().fold(0.0, f64::max);
                assert!(
                    worst < 8.0,
                    "longest gap {worst:.1} s ({noise_s:e} s noise)"
                );
                let p99 = errs[(errs.len() - 1) * 99 / 100];
                assert!(p99 < 2_000.0, "p99 error {p99:.0} m ({noise_s:e} s noise)");
            }
        }
    }

    /// Publish gaps (s) and true errors (m), both sorted, of one aircraft
    /// flown for 10 minutes past four receivers.
    fn fly_four_rx(spots: &[(f64, f64); 4], noise_s: f64, seed: u64) -> (Vec<f64>, Vec<f64>) {
        let (gaps, errs, _) = fly_four_rx_out(spots, noise_s, seed, false);
        (gaps, errs)
    }

    /// The same flight with --hold-back as given; also every published
    /// fix as (flight time s, true heading rad, SBS line).
    #[allow(clippy::type_complexity)]
    fn fly_four_rx_out(
        spots: &[(f64, f64); 4],
        noise_s: f64,
        seed: u64,
        hold_back: bool,
    ) -> (Vec<f64>, Vec<f64>, Vec<(f64, f64, String)>) {
        let mut rng = seed;
        let mut uniform = move || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            (rng >> 11) as f64 / (1u64 << 53) as f64
        };
        let mut st = State::new(0, 1.0, false, false, (1.8e9, Instant::now()));
        st.hold_back = hold_back;
        let (out_tx, mut out_rx) = tokio::sync::mpsc::channel(8);
        st.set_output(out_tx);
        let mut lines = Vec::new();
        let mut ids = Vec::new();
        for (i, (lat, lon)) in spots.iter().enumerate() {
            let mut info = rx_info(&format!("rx{i}"));
            info.geo = Geodetic {
                lat_deg: *lat,
                lon_deg: *lon,
                alt_m: 300.0,
            };
            info.ecef = info.geo.to_ecef();
            ids.push(st.add(info).idx);
        }
        let icao = Icao(0x33FFDB);
        st.alts_ft.insert(icao, 15_000);
        let (clat, clon) = (42.9, 12.7);
        let (mut x, mut y, mut hdg) = (-20_000.0f64, -10_000.0f64, 0.6f64);
        let t0 = st.t0_unix;
        let (mut published, mut errs) = (Vec::new(), Vec::new());
        let dt = 0.25;
        for step in 0..2400 {
            let t = step as f64 * dt;
            // 60 s straight, then 30 s at 3°/s, turning left and right in turn.
            if t % 90.0 >= 60.0 {
                hdg += if (t / 90.0) as i64 % 2 == 0 {
                    0.0524
                } else {
                    -0.0524
                } * dt;
            }
            x += 120.0 * hdg.sin() * dt;
            y += 120.0 * hdg.cos() * dt;
            if x.abs() > 40_000.0 || y.abs() > 40_000.0 {
                hdg += std::f64::consts::PI;
            }
            let truth = Geodetic {
                lat_deg: clat + y / 111_320.0,
                lon_deg: clon + x / (111_320.0 * clat.to_radians().cos()),
                alt_m: 15_000.0 * 0.3048,
            };
            st.t0_unix = t0 + t;
            let now = st.scaled_now();
            st.ac_log.entry(icao).or_default().seen = now;
            let cluster: Cluster = ids
                .iter()
                .map(|&r| {
                    let range = dist(&truth.to_ecef(), &st.receivers[r].ecef) / C_MPS;
                    // Box-Muller timing noise; 4 % of arrivals take a
                    // 1.5-4.5 µs multipath detour.
                    let (u1, u2) = (uniform().max(1e-300), uniform());
                    let jitter = (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos();
                    let detour = if uniform() < 0.04 {
                        1.5e-6 + 3e-6 * uniform()
                    } else {
                        0.0
                    };
                    (
                        r,
                        1000.0 + t + range + noise_s * jitter + detour,
                        noise_s.max(150e-9),
                        now,
                    )
                })
                .collect();
            let solved = st.counters.mlat.accepted;
            st.solve_cluster(icao, false, ids[0], &cluster, &ids, None);
            if st.counters.mlat.accepted > solved {
                published.push(t);
                errs.push(st.tracks[&icao].last_pos.unwrap().haversine_m(&truth));
            }
            while let Ok(msg) = out_rx.try_recv() {
                if let crate::shard::OutMsg::Fix(row) = msg {
                    lines.push((t, hdg, row.published.sbs_line.clone()));
                }
            }
        }
        let mut gaps: Vec<f64> = published.windows(2).map(|w| w[1] - w[0]).collect();
        gaps.sort_by(f64::total_cmp);
        errs.sort_by(f64::total_cmp);
        (gaps, errs, lines)
    }

    const SQUARE: [(f64, f64); 4] = [(43.2, 12.3), (43.2, 13.1), (42.6, 12.3), (42.6, 13.1)];

    #[test]
    fn a_held_back_aircraft_is_published_once_its_fixes_line_up() {
        let (_, _, free) = fly_four_rx_out(&SQUARE, 100e-9, 7919, false);
        let (gaps, errs, held) = fly_four_rx_out(&SQUARE, 100e-9, 7919, true);
        // With nothing held the first fix is out at once; held back, the
        // aircraft appears when a few seconds of fixes agree on a line.
        assert!(free[0].0 < 1.0, "first fix at {:.1} s", free[0].0);
        assert!(
            (2.0..15.0).contains(&held[0].0),
            "first published fix at {:.1} s",
            held[0].0
        );
        // After that it is not starved, and it has lost few fixes.
        let worst = gaps.iter().copied().fold(0.0, f64::max);
        assert!(worst < 8.0, "longest gap {worst:.1} s");
        assert!(
            held.len() * 10 >= free.len() * 9,
            "{} of {} fixes published",
            held.len(),
            free.len()
        );
        let p99 = errs[(errs.len() - 1) * 99 / 100];
        assert!(p99 < 2_000.0, "p99 error {p99:.0} m");
    }

    #[test]
    fn published_fixes_carry_speed_and_track_in_the_basestation_fields() {
        let (_, _, lines) = fly_four_rx_out(&SQUARE, 100e-9, 7919, true);
        let (mut with_velocity, mut gs_err, mut trk_err) = (0usize, Vec::new(), Vec::new());
        for (_, hdg, line) in &lines {
            let f: Vec<&str> = line.trim_end().split(',').collect();
            assert_eq!(f.len(), 22, "a BaseStation line has 22 fields: {line}");
            assert_eq!((f[0], f[1]), ("MSG", "3"));
            assert_eq!(f[11], "15000", "altitude, field 12");
            assert!(f[14].starts_with("4") && f[15].starts_with("1"), "lat, lon");
            if f[12].is_empty() {
                assert!(f[13].is_empty(), "speed and track come together");
                continue;
            }
            with_velocity += 1;
            // Whole knots and degrees, as mlat-server writes them.
            let (gs, trk): (u32, u32) = (f[12].parse().unwrap(), f[13].parse().unwrap());
            assert!(trk < 360);
            gs_err.push((f64::from(gs) - 120.0 / KT_MPS).abs());
            let want = hdg.to_degrees().rem_euclid(360.0);
            let d = (f64::from(trk) - want).abs() % 360.0;
            trk_err.push(d.min(360.0 - d));
        }
        assert!(
            with_velocity * 10 >= lines.len() * 8,
            "{with_velocity} of {} fixes carry a velocity",
            lines.len()
        );
        gs_err.sort_by(f64::total_cmp);
        trk_err.sort_by(f64::total_cmp);
        // The aircraft flies 233 kt and spends a third of the time in a
        // 3°/s turn, where a straight-line fit trails the heading.
        let (gs50, trk50) = (gs_err[gs_err.len() / 2], trk_err[trk_err.len() / 2]);
        assert!(gs50 < 15.0, "median speed error {gs50:.0} kt");
        assert!(trk50 < 10.0, "median track error {trk50:.0}°");
    }

    #[test]
    fn a_fix_from_five_receivers_is_never_held_back() {
        let (mut st, icao, cluster) = solvable_sky();
        st.hold_back = true;
        let members: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        st.solve_cluster(icao, false, 0, &cluster[..4], &members, None);
        assert_eq!(
            (st.counters.mlat.held, st.counters.mlat.accepted),
            (1, 0),
            "the first 4-receiver fix of an aircraft is held"
        );
        // It still counts as the aircraft's fix: the next one is gated
        // against it and backs off from it.
        assert_eq!(st.ac_log[&icao].fixes.len(), 1);
        st.tracks.get_mut(&icao).unwrap().last_attempt_scaled = 0.0;
        st.tracks.get_mut(&icao).unwrap().last_time_scaled -= 30.0;
        st.solve_cluster(icao, false, 0, &cluster[..5], &members, None);
        assert_eq!(
            (st.counters.mlat.held, st.counters.mlat.accepted),
            (1, 1),
            "five receivers: published without a track"
        );
    }

    fn track_of(fixes: &[(f64, f64, f64, f64)]) -> (State, Icao) {
        // (stamp s, east m, north m, err m) around 55°N 15°E.
        let mut st = state();
        let icao = Icao(0x4CAD2A);
        let a = st.ac_log.entry(icao).or_default();
        for &(t, e, n, err_m) in fixes {
            a.fixes.push_back(Fix {
                t,
                stamp: t,
                pos: Geodetic {
                    lat_deg: 55.0 + n / 111_320.0,
                    lon_deg: 15.0 + e / (111_320.0 * 55f64.to_radians().cos()),
                    alt_m: 10_973.0,
                },
                err_m,
            });
        }
        (st, icao)
    }

    #[test]
    fn a_straight_track_gives_its_speed_and_heading() {
        // 200 m/s on heading 060°, a fix every second for 8 s, 60 m of
        // scatter across the track.
        let (ve, vn) = (
            200.0 * 60f64.to_radians().sin(),
            200.0 * 60f64.to_radians().cos(),
        );
        let fixes: Vec<_> = (0..9)
            .map(|i| {
                let t = 100.0 + f64::from(i);
                let wobble = if i % 2 == 0 { 60.0 } else { -60.0 };
                (
                    t,
                    ve * f64::from(i) - wobble * 0.5,
                    vn * f64::from(i) + wobble * 0.87,
                    80.0,
                )
            })
            .collect();
        let (st, icao) = track_of(&fixes);
        let m = st.track_motion(icao).expect("nine fixes on a line");
        assert!((m.gs_mps - 200.0).abs() < 10.0, "{} m/s", m.gs_mps);
        assert!((m.track_deg - 60.0).abs() < 3.0, "{}°", m.track_deg);
        assert!(m.sigma_v_mps < VEL_MAX_SIGMA_MPS);
        // The fitted position sits on the track at the newest fix.
        assert!(
            m.pos
                .haversine_m(&st.ac_log[&icao].fixes.back().unwrap().pos)
                < 80.0
        );
    }

    #[test]
    fn fixes_that_do_not_line_up_are_not_a_track() {
        // Two fixes: no track yet.
        let (st, icao) = track_of(&[(100.0, 0.0, 0.0, 80.0), (103.0, 600.0, 0.0, 80.0)]);
        assert!(st.track_motion(icao).is_none(), "two fixes");
        // Three inside a second: their noise would be the velocity.
        let (st, icao) = track_of(&[
            (100.0, 0.0, 0.0, 80.0),
            (100.4, 80.0, 0.0, 80.0),
            (100.8, 160.0, 0.0, 80.0),
        ]);
        assert!(st.track_motion(icao).is_none(), "no span");
        // A ghost 5 km off among good fixes.
        let (st, icao) = track_of(&[
            (100.0, 0.0, 0.0, 80.0),
            (102.0, 400.0, 0.0, 80.0),
            (104.0, 800.0, 5_000.0, 80.0),
            (106.0, 1_200.0, 0.0, 80.0),
        ]);
        assert!(st.track_motion(icao).is_none(), "a ghost in the window");
        // Faster than anything flies.
        let (st, icao) = track_of(&[
            (100.0, 0.0, 0.0, 80.0),
            (102.0, 2_000.0, 0.0, 80.0),
            (104.0, 4_000.0, 0.0, 80.0),
        ]);
        assert!(st.track_motion(icao).is_none(), "1000 m/s");
        // Poor fixes over a short span: a line, but its velocity is
        // anyone's guess.
        let (st, icao) = track_of(&[
            (100.0, 0.0, 0.0, 400.0),
            (101.0, 200.0, 0.0, 400.0),
            (102.0, 400.0, 0.0, 400.0),
        ]);
        assert!(st.track_motion(icao).is_none(), "velocity unknown");
    }

    #[test]
    fn a_turn_is_followed_with_the_short_window() {
        // 100 m/s, straight east for 12 s, then a 6°/s turn to the left
        // for 8 s: the last 20 s are no line, the last 10 s nearly one.
        let mut fixes = Vec::new();
        let (mut e, mut n, mut hdg) = (0.0f64, 0.0f64, 90f64.to_radians());
        for i in 0..=20 {
            fixes.push((100.0 + f64::from(i), e, n, 60.0));
            if i >= 12 {
                hdg -= 6f64.to_radians();
            }
            e += 100.0 * hdg.sin();
            n += 100.0 * hdg.cos();
        }
        let (st, icao) = track_of(&fixes);
        let m = st.track_motion(icao).expect("a track");
        let now_deg = (hdg.to_degrees() + 6.0).rem_euclid(360.0);
        let lag = (m.track_deg - now_deg).abs();
        assert!(
            lag < 35.0,
            "track {:.0}° against a heading of {now_deg:.0}°",
            m.track_deg
        );
    }

    #[test]
    fn the_vertical_rate_is_the_slope_of_the_reported_altitudes() {
        let mut st = state();
        let rx = st.add(rx_info("a"));
        let icao = Icao(0x3944F1);
        // Climbing 1500 ft/min, a DF4 every second, 25 ft steps.
        for i in 0..15 {
            let alt = 10_000 + ((25.0 * f64::from(i)) as i32 / 25) * 25;
            let f = mb_modes::frames::df4(icao, 0, alt).unwrap();
            st.on_mlat(
                rx,
                1e6 * f64::from(i),
                &hex::encode(f),
                500.0 + f64::from(i),
            );
            if i == 5 {
                assert_eq!(st.vertical_rate_fpm(icao, 505.0), None, "5 s of altitudes");
            }
        }
        let v = st
            .vertical_rate_fpm(icao, 514.5)
            .expect("14 s of altitudes");
        assert!((v - 1500.0).abs() < 100.0, "{v} ft/min");
        assert_eq!(st.vertical_rate_fpm(icao, 530.0), None, "no recent report");
        // Level flight reads zero.
        let level = Icao(0x3944F2);
        for i in 0..15 {
            let f = mb_modes::frames::surveillance_reply(0, level, Some(4_500), true).unwrap();
            st.on_mlat(
                rx,
                1e6 * f64::from(i),
                &hex::encode(f),
                500.0 + f64::from(i),
            );
        }
        assert_eq!(st.vertical_rate_fpm(level, 514.5), Some(0.0));
    }

    #[test]
    fn a_basestation_line_puts_speed_track_and_vertical_rate_where_readsb_reads_them() {
        let pos = Geodetic {
            lat_deg: 47.12345,
            lon_deg: -1.54321,
            alt_m: 0.0,
        };
        let m = Motion {
            gs_mps: 231.5, // 450 kt
            track_deg: 359.7,
            vn_mps: 231.5,
            ve_mps: -1.2,
            pos,
            sigma_m: 40.0,
            sigma_v_mps: 3.0,
        };
        let line = sbs_line(Icao(0x3C6444), 1.8e9, 36_000, &pos, Some(&m), Some(-1216.4));
        let f: Vec<&str> = line.trim_end().split(',').collect();
        assert_eq!(f.len(), 22);
        assert_eq!(f[4], "3C6444");
        assert_eq!(f[11], "36000", "field 12: altitude ft");
        assert_eq!(f[12], "450", "field 13: ground speed kt");
        assert_eq!(f[13], "0", "field 14: track, 359.7 rounds to 0, not 360");
        assert_eq!((f[14], f[15]), ("47.12345", "-1.54321"));
        assert_eq!(f[16], "-1216", "field 17: vertical rate ft/min");
        assert!(line.ends_with(",0\r\n"));
        // No track yet: the 0.4 line, velocity fields empty.
        let bare = sbs_line(Icao(0x3C6444), 1.8e9, 36_000, &pos, None, None);
        let f: Vec<&str> = bare.trim_end().split(',').collect();
        assert_eq!((f[12], f[13], f[16]), ("", "", ""));
        assert_eq!(f.len(), 22);
    }

    #[test]
    fn replies_of_every_format_are_used_and_the_rest_counted() {
        let mut st = state();
        let rx = st.add(rx_info("a"));
        let icao = Icao(0x3944F1);
        let now = st.scaled_now();
        for (i, df) in [0u8, 4, 5, 16, 20, 21].into_iter().enumerate() {
            let f = mb_modes::frames::surveillance_reply(df, icao, Some(21_000), false).unwrap();
            st.on_mlat(rx, 1000.0 * i as f64, &hex::encode(f), now);
        }
        st.on_mlat(
            rx,
            9000.0,
            &hex::encode(mb_modes::frames::df11(icao, 5)),
            now,
        );
        assert_eq!(st.counters.intake.mlat_msgs, 7);
        assert_eq!(st.counters.intake.mlat_unused, 0);
        assert_eq!(st.groups.len(), 7);
        assert!(st.groups.values().all(|g| g.icao == icao && !g.df17));
        for df in [0usize, 4, 5, 11, 16, 20, 21] {
            assert_eq!(st.counters.mlat_df_used[df], 1, "DF{df}");
        }
        // An ADS-B frame sent as mlat, an extended-length message, junk.
        let adsb = "8d40621d58c382d690c8ac2863a7";
        st.on_mlat(rx, 1.0, adsb, now);
        st.on_mlat(rx, 2.0, &"c0".repeat(14), now);
        st.on_mlat(rx, 3.0, "zz", now);
        st.on_mlat(rx, 4.0, "5d3c64", now);
        assert_eq!(st.counters.intake.mlat_unused, 2);
        assert_eq!(st.counters.mlat_df_unused[17], 1);
        assert_eq!(st.counters.mlat_df_unused[24], 1);
        assert_eq!(st.counters.intake.mlat_invalid, 2);
        assert_eq!(st.groups.len(), 7);
    }

    #[test]
    fn an_acas_reply_gives_the_altitude_a_solve_needs() {
        // An aircraft no radar interrogates: DF11 squitters and DF0 ACAS
        // replies. 0.4.9 read altitude from DF4 only and never solved it.
        let (mut st, _, cluster) = solvable_sky();
        let icao = Icao(0x4B1234);
        let members: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        st.ac_log.entry(icao).or_default().seen = st.scaled_now();
        st.solve_cluster(icao, false, 0, &cluster, &members, None);
        assert_eq!(st.counters.mlat.no_altitude, 1);
        assert_eq!(st.counters.mlat.solves, 0);
        let rx = RxRef {
            idx: members[0],
            gen: st.gens[members[0]],
        };
        let f = mb_modes::frames::surveillance_reply(0, icao, Some(36_000), false).unwrap();
        let now = st.scaled_now();
        st.on_mlat(rx, 1.0, &hex::encode(f), now);
        assert_eq!(st.alts_ft.get(&icao), Some(&36_000));
        st.solve_cluster(icao, false, 0, &cluster, &members, None);
        assert_eq!(st.counters.mlat.accepted, 1);
    }

    #[test]
    fn a_dropped_group_is_counted_under_its_reason() {
        let (mut st, icao, cluster) = solvable_sky();
        let group = |n: usize| Group {
            created: Instant::now(),
            icao,
            df17: false,
            entries: cluster[..n].iter().map(|c| (c.0, c.1, c.3)).collect(),
            claimed: None,
        };
        for n in 1..=3 {
            st.solve_group(&group(n));
        }
        assert_eq!(
            (
                st.counters.mlat.rx1,
                st.counters.mlat.rx2,
                st.counters.mlat.rx3
            ),
            (1, 1, 1)
        );
        // Four receivers heard it; no pair of them has a clock model.
        st.solve_group(&group(4));
        assert_eq!(st.counters.mlat.unsynced, 1);
        assert_eq!(st.counters.mlat.groups, 4);
        assert_eq!(st.counters.mlat.solves, 0);
        // The self-truth path keeps its own account.
        st.solve_group(&Group {
            df17: true,
            ..group(3)
        });
        assert_eq!((st.counters.adsb.groups, st.counters.adsb.rx3), (1, 1));
        assert_eq!(st.counters.mlat.groups, 4);
    }

    #[test]
    fn a_clock_reset_that_names_a_frequency_changes_the_clock() {
        let mut st = state();
        let rx = st.add(rx_info("a"));
        assert_eq!(st.receivers[rx.idx].freq_hz, 12e6);
        // "Decoder mode changed to RADARCAPE": nanoseconds from here on.
        st.clock_reset(rx, Some(1e9));
        assert_eq!(st.receivers[rx.idx].freq_hz, 1e9);
        assert!(st.receivers[rx.idx].gps);
        // A jump or a rollover names none; nonsense is ignored.
        st.clock_reset(rx, None);
        st.clock_reset(rx, Some(0.0));
        st.clock_reset(rx, Some(f64::NAN));
        assert_eq!(st.receivers[rx.idx].freq_hz, 1e9);
        assert_eq!(st.counters.intake.clock_resets, 4);
    }

    #[test]
    fn self_truth_scores_a_fix_against_the_position_its_own_frame_carries() {
        let (mut st, icao, cluster) = solvable_sky();
        let (out_tx, mut out_rx) = tokio::sync::mpsc::channel(8);
        st.set_output(out_tx);
        let members: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        // The frame claims a point 0.01° (1.1 km) north of where the
        // timing puts the aircraft.
        let claimed = Geodetic {
            lat_deg: 47.11,
            lon_deg: -1.4,
            alt_m: 0.0,
        };
        st.solve_cluster(icao, true, 0, &cluster, &members, Some(claimed));
        assert_eq!(st.counters.adsb.accepted, 1);
        assert_eq!(st.counters.mlat.accepted, 0, "not a published fix");
        let Ok(crate::shard::OutMsg::SelfTruth(line)) = out_rx.try_recv() else {
            panic!("a self-truth row");
        };
        let f: Vec<&str> = line.trim_end().split(',').collect();
        let err: f64 = f[2].parse().unwrap();
        assert!((err - 1_113.0).abs() < 20.0, "{err} m");
    }

    #[test]
    fn receivers_that_fit_worse_than_stated_raise_the_published_estimate() {
        let csv_err = |excess: f64| {
            let (mut st, icao, cluster) = solvable_sky();
            let (out_tx, mut out_rx) = tokio::sync::mpsc::channel(8);
            st.set_output(out_tx);
            for b in st.rx_bias.iter_mut() {
                b.excess_var = excess;
            }
            let members: Vec<usize> = cluster.iter().map(|c| c.0).collect();
            st.solve_cluster(icao, false, 0, &cluster, &members, None);
            let Ok(crate::shard::OutMsg::Fix(row)) = out_rx.try_recv() else {
                panic!("a fix");
            };
            let err: f64 = row.csv_line.split(',').nth(7).unwrap().parse().unwrap();
            (err, st.rx_bias[members[0]].excess_var)
        };
        let (as_stated, learned) = csv_err(0.0);
        let (noisy, _) = csv_err(8.0);
        assert!(as_stated > 0.0);
        assert!(
            (noisy / as_stated - 3.0).abs() < 0.5,
            "nine times the variance, three times the error: {noisy} vs {as_stated}"
        );
        // The solve itself fits exactly; the record moves toward "better
        // than stated".
        assert!(learned < 0.0);
    }

    /// (receiver slot, arrival time, sigma, arrival stamp): solve_cluster's input.
    type Cluster = Vec<(usize, f64, f64, f64)>;

    /// Six receivers around Nantes and an aircraft at FL360 among them; the
    /// cluster tuples carry exact arrival times in one clock.
    fn solvable_sky() -> (State, Icao, Cluster) {
        // A clock well past zero: a fresh track's attempt stamps are 0.
        let mut st = State::new(0, 1.0, false, false, (1.8e9, Instant::now()));
        let spots = [
            (47.0, -1.5),
            (47.5, -1.0),
            (46.6, -0.9),
            (47.3, -2.2),
            (46.7, -2.0),
            (47.6, -1.7),
        ];
        let truth = Geodetic {
            lat_deg: 47.1,
            lon_deg: -1.4,
            alt_m: 36_000.0 * 0.3048,
        };
        let mut cluster = Vec::new();
        for (i, (lat, lon)) in spots.iter().enumerate() {
            let mut info = rx_info(&format!("rx{i}"));
            info.geo = Geodetic {
                lat_deg: *lat,
                lon_deg: *lon,
                alt_m: 40.0,
            };
            info.ecef = info.geo.to_ecef();
            let r = st.add(info);
            let t = 100.0 + dist(&truth.to_ecef(), &st.receivers[r.idx].ecef) / mb_core::C_MPS;
            cluster.push((r.idx, t, 100e-9, st.scaled_now()));
        }
        let icao = Icao(0x3C6444);
        st.alts_ft.insert(icao, 36_000);
        st.ac_log.entry(icao).or_default().seen = st.scaled_now();
        (st, icao, cluster)
    }

    #[test]
    fn a_refused_four_receiver_fix_does_not_hold_back_the_next_frame() {
        let (mut st, icao, cluster) = solvable_sky();
        let now = st.scaled_now();
        let truth = Geodetic {
            lat_deg: 47.1,
            lon_deg: -1.4,
            alt_m: 0.0,
        };
        // A live track whose velocity points 20 km away: the 4-receiver fix
        // at the truth disagrees with it and is refused.
        st.tracks.insert(
            icao,
            Track {
                last_pos: Some(truth),
                last_time_scaled: now - 10.0,
                ..Track::default()
            },
        );
        let off = Geodetic {
            lat_deg: 47.28,
            ..truth
        };
        let a = st.ac_log.get_mut(&icao).unwrap();
        for t in [now - 15.0, now - 10.0] {
            a.fixes.push_back(Fix {
                t,
                stamp: t,
                pos: off,
                err_m: 150.0,
            });
        }
        let members: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        st.solve_cluster(icao, false, 0, &cluster[..4], &members, None);
        assert_eq!(
            st.counters.mlat.accepted, 0,
            "the ghost-shaped 4-rx fix is refused"
        );
        // The next frame, heard by all six, comes well inside the backoff.
        st.solve_cluster(icao, false, 0, &cluster, &members, None);
        assert_eq!(st.counters.mlat.accepted, 1, "the 6-rx fix is not blocked");
    }

    #[test]
    fn four_receiver_attempts_still_back_off() {
        let (mut st, icao, cluster) = solvable_sky();
        let members: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        // First fix of a new aircraft: no track, the 4-rx fix is published.
        st.solve_cluster(icao, false, 0, &cluster[..4], &members, None);
        assert_eq!(st.counters.mlat.accepted, 1);
        // Straight after: gated, inside the backoff, not even attempted.
        let rejected = st.counters.mlat.rejected();
        st.solve_cluster(icao, false, 0, &cluster[..4], &members, None);
        assert_eq!(
            (st.counters.mlat.accepted, st.counters.mlat.rejected()),
            (1, rejected)
        );
    }

    #[test]
    fn a_track_across_the_antimeridian_predicts_along_itself() {
        let mut st = state();
        let icao = Icao(0x7C0001);
        let a = st.ac_log.entry(icao).or_default();
        let at = |lon_deg: f64| Geodetic {
            lat_deg: 0.0,
            lon_deg,
            alt_m: 11_000.0,
        };
        for (t, lon) in [(100.0, 179.98), (105.0, 179.99)] {
            a.fixes.push_back(Fix {
                t,
                stamp: t,
                pos: at(lon),
                err_m: 150.0,
            });
        }
        let fix = fix_at(0.0, -180.0, 150.0);
        let fix = solve::Solution {
            pos: Geodetic {
                lat_deg: 0.0,
                ..fix.pos
            },
            ..fix
        };
        assert!(gate_passes(&st, icao, &fix, 110.0));
    }

    #[test]
    fn a_quarantined_receiver_that_recovers_is_readmitted() {
        let (mut st, icao, cluster) = solvable_sky();
        let members: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        let bad = cluster[5].0;
        st.rx_bias[bad] = RxBias {
            bias_s: 0.0,
            mad_s: 3e-6,
            n: 100,
            ..RxBias::default()
        };
        // Its timing is clean again; fixes from the other five score it.
        for _ in 0..100 {
            st.tracks.remove(&icao);
            st.solve_cluster(icao, false, 0, &cluster, &members, None);
        }
        assert!(
            st.rx_bias[bad].mad_s < QUARANTINE_MAD_S,
            "{}",
            st.rx_bias[bad].mad_s
        );
    }

    #[test]
    fn a_second_feeder_under_a_live_name_is_refused() {
        let mut s = state();
        let first = rx_info("shared");
        // Its connection read a heartbeat just now.
        first
            .last_read
            .store(s.scaled_now().to_bits(), Ordering::Relaxed);
        let a = s.add(first);
        assert!(s.add_receiver(rx_info("shared")).is_none());
        assert!(s.live(a), "the first keeps its slot");
    }

    #[test]
    fn a_reconnect_over_a_quiet_connection_takes_the_slot() {
        let mut s = state();
        let old = rx_info("feeder");
        // Last heard 160 s ago: a link that died without closing.
        old.last_read
            .store((s.scaled_now() - 160.0).to_bits(), Ordering::Relaxed);
        let a = s.add(old);
        let b = s
            .add_receiver(rx_info("feeder"))
            .expect("replaces the quiet one");
        assert!(!s.live(a) && s.live(b));
    }

    #[test]
    fn a_feeder_between_heartbeats_is_still_live() {
        // mlat-client heartbeats every 120 s when there is no traffic; a
        // quiet night feeder heard 100 s ago is live, and a same-name
        // stranger does not take its slot (0.4.8 judged it dead at 65 s).
        let mut s = state();
        let first = rx_info("Home");
        first
            .last_read
            .store((s.scaled_now() - 100.0).to_bits(), Ordering::Relaxed);
        let a = s.add(first);
        assert!(s.add_receiver(rx_info("Home")).is_none());
        assert!(s.live(a));
    }

    #[test]
    fn the_same_uuid_reconnecting_replaces_a_live_connection_at_once() {
        let mut s = state();
        let mut old = rx_info("feeder");
        old.uuid = Some("aaaa-1111".into());
        old.last_read
            .store(s.scaled_now().to_bits(), Ordering::Relaxed);
        let a = s.add(old);
        let mut again = rx_info("feeder");
        again.uuid = Some("aaaa-1111".into());
        let b = s
            .add_receiver(again)
            .expect("the same feeder, no 90 s wait");
        assert!(!s.live(a) && s.live(b));
        assert_eq!(s.receivers[b.idx].user, "feeder", "keeps its name");
    }

    #[test]
    fn a_second_feeder_with_its_own_uuid_is_admitted_under_an_alias() {
        let mut s = state();
        let mut first = rx_info("Home");
        first.uuid = Some("aaaa-1111-zzzz".into());
        first
            .last_read
            .store(s.scaled_now().to_bits(), Ordering::Relaxed);
        let a = s.add(first);
        let mut other = rx_info("Home");
        other.uuid = Some("bbbb-2222-yyyy".into());
        let b = s.add_receiver(other).expect("a different feeder is let in");
        assert!(s.live(a) && s.live(b));
        assert_eq!(s.receivers[a.idx].user, "Home");
        assert_eq!(s.receivers[b.idx].user, "Home-bbbb2222");
        assert_eq!(s.by_user.len(), 2);
        // Its own reconnect lands on its alias, and the first never drops.
        s.receivers[b.idx]
            .last_read
            .store(s.scaled_now().to_bits(), Ordering::Relaxed);
        let mut again = rx_info("Home");
        again.uuid = Some("bbbb-2222-yyyy".into());
        let b2 = s.add_receiver(again).expect("its alias is its own");
        assert!(s.live(a) && !s.live(b) && s.live(b2));
        assert_eq!(s.receivers[b2.idx].user, "Home-bbbb2222");
        // A stranger without a uuid is still refused.
        assert!(s.add_receiver(rx_info("Home")).is_none());
    }

    #[test]
    fn a_reconnect_forgets_the_old_clocks_pending_times() {
        let mut s = state();
        let a = s.add(rx_info("a"));
        let b = s.add(rx_info("b"));
        s.syncpoints.insert(
            ("e".into(), "o".into()),
            SyncPoint {
                created: Instant::now(),
                reporters: vec![(a.idx, 1.0, 1.1), (b.idx, 2.0, 2.1)],
            },
        );
        let b2 = s.add(rx_info("b"));
        assert_eq!(b2.idx, b.idx, "same slot, new clock");
        let sp = &s.syncpoints[&("e".to_string(), "o".to_string())];
        assert_eq!(sp.reporters, vec![(a.idx, 1.0, 1.1)]);
    }

    #[test]
    fn a_track_faster_than_an_aircraft_only_bounds_reach() {
        let mut st = state();
        let icao = Icao(0x4CAD2B);
        let a = st.ac_log.entry(icao).or_default();
        let at = |lon_deg: f64| Geodetic {
            lat_deg: 55.0,
            lon_deg,
            alt_m: 11_000.0,
        };
        for (t, lon) in [(100.0, 15.0), (105.0, 15.8)] {
            // 51 km in 5 s
            a.fixes.push_back(Fix {
                t,
                stamp: t,
                pos: at(lon),
                err_m: 150.0,
            });
        }
        let p = st.track_prediction(icao, 11_000.0, 110.0).unwrap();
        assert_eq!((p.pos.lon_deg, p.reach_m), (15.8, MAX_SPEED_MPS * 5.0));
    }

    /// Three receivers and an aircraft at 20,000 ft, timing exact:
    /// (state, aircraft, cluster of the three, truth).
    fn three_sky(spots: [(f64, f64); 3], truth: (f64, f64)) -> (State, Icao, Cluster, Geodetic) {
        let mut st = State::new(0, 1.0, false, false, (1.8e9, Instant::now()));
        st.min_receivers = 3;
        let truth = Geodetic {
            lat_deg: truth.0,
            lon_deg: truth.1,
            alt_m: 20_000.0 * 0.3048,
        };
        let mut cluster = Vec::new();
        for (i, (lat, lon)) in spots.iter().enumerate() {
            let mut info = rx_info(&format!("rx{i}"));
            info.geo = Geodetic {
                lat_deg: *lat,
                lon_deg: *lon,
                alt_m: 40.0,
            };
            info.ecef = info.geo.to_ecef();
            let r = st.add(info);
            let t = 100.0 + dist(&truth.to_ecef(), &st.receivers[r.idx].ecef) / mb_core::C_MPS;
            cluster.push((r.idx, t, 100e-9, st.scaled_now()));
        }
        let icao = Icao(0x4B1234);
        let now = st.scaled_now();
        st.note_altitude(icao, 20_000, now);
        st.ac_log.entry(icao).or_default().seen = now;
        (st, icao, cluster, truth)
    }

    const TRIANGLE: [(f64, f64); 3] = [(47.0, -1.5), (47.5, -1.0), (46.6, -0.9)];

    #[test]
    fn a_three_receiver_fix_is_held_until_its_fixes_line_up_then_published_as_three_stations() {
        let (mut st, icao, cluster, truth) = three_sky(TRIANGLE, (47.05, -1.15));
        // Not a matter of --hold-back: nothing else can vouch for it.
        st.hold_back = false;
        let (out_tx, mut out_rx) = tokio::sync::mpsc::channel(16);
        st.set_output(out_tx);
        let ids: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        let t0 = st.t0_unix;
        let mut held_before_first = None;
        for step in 0..8 {
            // A frame every 1.5 s, the aircraft reporting its altitude.
            let dt = 1.5 * f64::from(step);
            st.t0_unix = t0 + dt;
            let now = st.scaled_now();
            st.note_altitude(icao, 20_000, now);
            let frame: Cluster = cluster.iter().map(|c| (c.0, c.1 + dt, c.2, now)).collect();
            st.solve_cluster(icao, false, ids[0], &frame, &ids, None);
            if st.counters.mlat3.accepted == 1 && held_before_first.is_none() {
                held_before_first = Some(st.counters.mlat3.held);
            }
        }
        let held = held_before_first.expect("published within 12 s");
        assert!(
            held >= 2,
            "{held} fixes held before the first was published"
        );
        assert_eq!(
            st.counters.mlat.accepted, 0,
            "counted apart from 4+ receivers"
        );
        let Ok(crate::shard::OutMsg::Fix(row)) = out_rx.try_recv() else {
            panic!("a published fix");
        };
        let csv: Vec<&str> = row.csv_line.split(',').collect();
        assert_eq!((csv[8], csv[9]), ("3", "3"), "receiver count in the CSV");
        assert!(row.published.result_line.contains("\"nstations\":3"));
        let fix = Geodetic {
            lat_deg: row.lat,
            lon_deg: row.lon,
            alt_m: truth.alt_m,
        };
        assert!(fix.haversine_m(&truth) < 5.0);
        // Its error is the bound from layout and altitude, not a residual.
        let err: f64 = csv[7].parse().unwrap();
        assert!((20.0..MAX_ERR_3RX_M).contains(&err), "{err} m");
    }

    #[test]
    fn three_receivers_need_an_altitude_the_aircraft_reported_just_now() {
        let (mut st, icao, cluster, _) = three_sky(TRIANGLE, (47.05, -1.15));
        let ids: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        let now = st.scaled_now();
        // The last report is 11 s old.
        st.ac_log.get_mut(&icao).unwrap().alts.clear();
        st.note_altitude(icao, 20_000, now - 11.0);
        st.solve_cluster(icao, false, ids[0], &cluster, &ids, None);
        assert_eq!(st.counters.mlat3.alt_stale, 1);
        // None at all.
        st.alts_ft.remove(&icao);
        st.solve_cluster(icao, false, ids[0], &cluster, &ids, None);
        assert_eq!(st.counters.mlat3.no_altitude, 1);
        assert_eq!(st.counters.mlat3.solves, 0);
        // Reported again: solved (and held, as a first fix).
        st.note_altitude(icao, 20_000, now);
        st.solve_cluster(icao, false, ids[0], &cluster, &ids, None);
        assert_eq!((st.counters.mlat3.solves, st.counters.mlat3.held), (1, 1));
    }

    #[test]
    fn with_min_receivers_four_a_frame_three_receivers_heard_is_dropped() {
        let (mut st, icao, cluster, _) = three_sky(TRIANGLE, (47.05, -1.15));
        st.min_receivers = 4;
        let ids: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        st.solve_cluster(icao, false, ids[0], &cluster, &ids, None);
        assert_eq!(st.counters.mlat.small, 1);
        assert_eq!(st.counters.mlat3, Funnel::default(), "nothing attempted");
        st.solve_group(&Group {
            created: Instant::now(),
            icao,
            df17: false,
            entries: cluster.iter().map(|c| (c.0, c.1, c.3)).collect(),
            claimed: None,
        });
        assert_eq!(st.counters.mlat.rx3, 1);
        assert_eq!(st.counters.mlat3, Funnel::default());
    }

    #[test]
    fn a_three_receiver_fix_the_layout_cannot_bound_is_refused() {
        // Out past one corner of the triangle the hyperbolas cross at a
        // shallow angle: 100 ns of timing is over 500 m of position.
        let (mut st, icao, cluster, _) = three_sky(TRIANGLE, (47.6, -1.9));
        let ids: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        st.solve_cluster(icao, false, ids[0], &cluster, &ids, None);
        assert_eq!(st.counters.mlat3.geometry, 1);
        assert_eq!(st.counters.mlat3.held + st.counters.mlat3.accepted, 0);
        // Receivers in a line: no position at all.
        let line = [(47.0, -1.5), (47.2, -1.3), (47.41, -1.1)];
        let (mut st, icao, cluster, _) = three_sky(line, (47.3, -1.6));
        let ids: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        st.solve_cluster(icao, false, ids[0], &cluster, &ids, None);
        assert_eq!(st.counters.mlat3.residual + st.counters.mlat3.geometry, 1);
        assert_eq!(st.counters.mlat3.held + st.counters.mlat3.accepted, 0);
    }

    #[test]
    fn two_positions_in_range_are_no_fix_unless_the_track_says_which() {
        // Behind a receiver, seen from the other two, two positions 28 km
        // apart fit the three arrival times exactly, both in radio range.
        let (mut st, icao, cluster, truth) = three_sky(TRIANGLE, (47.2, -1.7));
        let cluster: Cluster = cluster.iter().map(|c| (c.0, c.1, 50e-9, c.3)).collect();
        let ids: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        let obs: Vec<Observation> = cluster
            .iter()
            .map(|c| Observation {
                rx: st.receivers[c.0].ecef,
                t_s: c.1,
                err_s: c.2,
            })
            .collect();
        let roots = solve::solve_three(&obs, truth.alt_m, st.receivers[ids[0]].geo);
        assert_eq!(roots.len(), 2);
        let ghost = roots
            .iter()
            .map(|r| r.pos)
            .find(|p| p.haversine_m(&truth) > 20_000.0)
            .expect("the other position");
        st.solve_cluster(icao, false, ids[0], &cluster, &ids, None);
        assert_eq!(st.counters.mlat3.ambiguous, 1, "no track: no fix");
        // A track that has the aircraft at the true position picks it.
        let now = st.scaled_now();
        let track_at = |st: &mut State, pos: Geodetic| {
            let a = st.ac_log.get_mut(&icao).unwrap();
            a.fixes.clear();
            for age in [4.0, 2.0] {
                a.fixes.push_back(Fix {
                    t: now - age,
                    stamp: now - age,
                    pos,
                    err_m: 100.0,
                });
            }
            let t = st.tracks.entry(icao).or_default();
            t.last_attempt_scaled = 0.0;
            t.last_gated_attempt_scaled = 0.0;
            t.last_three_attempt_scaled = 0.0;
        };
        track_at(&mut st, truth);
        st.solve_cluster(icao, false, ids[0], &cluster, &ids, None);
        assert_eq!(st.counters.mlat3.ambiguous, 1);
        let last = st.ac_log[&icao].fixes.back().unwrap().pos;
        assert!(
            last.haversine_m(&truth) < 5.0,
            "the true position joined the track"
        );
        // A track at the other position gets that one, never the pair.
        track_at(&mut st, ghost);
        let before = st.ac_log[&icao].fixes.len();
        st.solve_cluster(icao, false, ids[0], &cluster, &ids, None);
        assert_eq!(st.counters.mlat3.ambiguous, 1);
        let fixes = &st.ac_log[&icao].fixes;
        assert!(
            fixes.len() == before || fixes.back().unwrap().pos.haversine_m(&ghost) < 5.0,
            "the fix follows its track or is refused"
        );
    }

    #[test]
    fn a_three_receiver_attempt_never_costs_a_frame_more_receivers_heard() {
        let (mut st, icao, cluster) = solvable_sky();
        st.min_receivers = 3;
        let now = st.scaled_now();
        st.note_altitude(icao, 36_000, now);
        let members: Vec<usize> = cluster.iter().map(|c| c.0).collect();
        // Three receivers hear one frame; all six the next, at once.
        st.solve_cluster(icao, false, 0, &cluster[..3], &members, None);
        assert_eq!(st.counters.mlat3.solves, 1);
        st.solve_cluster(icao, false, 0, &cluster, &members, None);
        assert_eq!(st.counters.mlat.accepted, 1, "inside the 0.4 s backoff");
        // And for 2 s after a fix like that, three receivers are not tried.
        st.tracks.get_mut(&icao).unwrap().last_three_attempt_scaled = 0.0;
        st.solve_cluster(icao, false, 0, &cluster[..3], &members, None);
        assert_eq!(
            (st.counters.mlat3.solves, st.counters.mlat3.backoff),
            (1, 1)
        );
        let t = st.tracks.get_mut(&icao).unwrap();
        t.last_full_time_scaled -= 3.0;
        t.last_attempt_scaled -= 3.0;
        st.solve_cluster(icao, false, 0, &cluster[..3], &members, None);
        assert_eq!(st.counters.mlat3.solves, 2);
    }

    #[test]
    fn a_position_no_receiver_could_hear_is_not_a_candidate() {
        let rx = Geodetic {
            lat_deg: 47.0,
            lon_deg: -1.5,
            alt_m: 40.0,
        };
        let at = |lon_deg: f64, alt_m: f64| Geodetic {
            lat_deg: 47.0,
            lon_deg,
            alt_m,
        };
        // 20,000 ft: the horizon is 350 km away.
        assert!(within_radio_range(&rx, &at(1.5, 6_096.0)), "228 km");
        assert!(!within_radio_range(&rx, &at(5.0, 6_096.0)), "494 km");
        // 1,000 ft: 98 km, with the allowance 148 km.
        assert!(within_radio_range(&rx, &at(0.0, 305.0)), "114 km");
        assert!(!within_radio_range(&rx, &at(1.0, 305.0)), "190 km");
    }
}
