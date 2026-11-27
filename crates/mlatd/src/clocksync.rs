//! Pairwise receiver clock synchronization, O(1) memory per pair.
//!
//! The first version stored a deque of raw observations and refit on
//! demand; at world scale (10k receivers, ~10⁶ co-hearing pairs) that costs
//! gigabytes, and the fit cost saturated a core. This version keeps
//! exponentially-weighted centered sufficient statistics
//! (Welford-with-decay: means and central moments, so large counter values
//! do not cause catastrophic cancellation): ~100 bytes per pair, O(1)
//! update, O(1) convert.
//!
//! Outlier handling is an online gate: once the model is warm, an
//! observation too far from prediction is rejected instead of ingested, so
//! a false sync source or a multipath spike cannot move the fit. A burst of
//! consecutive rejections resets the pair; that is the correct response to
//! a genuine clock jump.

/// Forgetting factor per accepted observation ≈ sliding window of ~1/(1−λ)
/// observations (~300), matching the old deque's effective span.
const LAMBDA: f64 = 0.9967;
/// Forgetting by time as well: an observation this old has weight 1/e.
/// Counting observations alone makes the window as long as the sync
/// traffic is thin. A pair that shares one ADS-B aircraft gets a few
/// observations a second, 300 of them span minutes, and over minutes a
/// crystal clock is not a straight line: the fit residual grows to
/// microseconds, the model's sigma with it, and the pair is refused or
/// poisons the solve (field scenario: 9 % of sync observations gated out,
/// 711 pair resets in 10 minutes, against 0.03 % and none in the lab,
/// where every pair shares eight aircraft). mlat-server follows a clock
/// with its last few sync points for the same reason. Whichever forgets
/// faster applies.
///
/// The value balances the two errors of a local straight line: timing
/// noise averages down with the window, wander grows with it (as τ^1.5),
/// and the best window moves only with the fourth root of their ratio.
/// Measured on the field scenario (clocks wandering 0.1 to 2 ppm/√h):
/// fixes over 1 km out 6.6 % with no time limit, 6.1 % at 40 s, 4.6 % at
/// 20 s, 2.7 % at 8 s, 1.8 % at 5 s, where pairs start to go unusable
/// for lack of weight; the lab scenarios, with eight aircraft on every
/// pair and no wander, score the same from 8 s to 20 s, and the hostile
/// one (one clock wandering) goes from p50 139 m to 51 m.
const TAU_S: f64 = 8.0;
/// Clock wander allowed for when a model is read past its last
/// observation: frequency random walk, 0.5 ppm per √hour, as a 1σ phase
/// error of this many seconds × age^1.5. 5 s on, 54 ns; 30 s on, 0.8 µs;
/// past about 55 s the conversion is refused (MAX_PRED_SIGMA_S). Without
/// it a pair whose shared aircraft left a minute ago still claimed the
/// sigma of its last fit.
const WANDER_S_PER_S15: f64 = 4.8e-9;
const MIN_WEIGHT: f64 = 8.0; // effective observations before usable
const MIN_SPAN_S: f64 = 5.0; // effective a-spread (via caa) before usable
/// The residual sigma a model starts with when it first becomes usable.
/// It used to start at zero: a model a few seconds old claimed the
/// receiver's jitter floor, weighed in the solve like a mature one, and
/// its first observations were gated at the 1 µs floor however poorly its
/// slope was known. The first fixes after a start (every model young at
/// once) were the worst of a run: the metro scenario's largest errors,
/// 7 km in 0.4.9 and one of 28 km with shorter-memory models, all fall
/// between 3.6 s and 4.1 s after the first message.
const YOUNG_SIGMA_S: f64 = 0.5e-6;
/// Online outlier gate: reject when |residual| > max(4σ, this floor).
const GATE_FLOOR_S: f64 = 1e-6;
/// Consecutive rejections treated as a clock jump: reset the model.
const RESET_AFTER_REJECTS: u32 = 8;
/// Refuse conversions whose prediction sigma exceeds this; a poisoned
/// observation is worse than a missing one.
const MAX_PRED_SIGMA_S: f64 = 2e-6;

#[derive(Default)]
pub struct PairModel {
    w: f64,   // total (decayed) weight
    ma: f64,  // weighted mean of t_from
    mb: f64,  // weighted mean of t_to
    caa: f64, // weighted central Σ (a−ma)²
    cab: f64, // weighted central Σ (a−ma)(b−mb)
    msq: f64, // EW mean of squared fit residuals (σ² estimate)
    rejects: u32,
    n_total: u64,
    /// Newest from-clock time accepted (seconds).
    last_a: f64,
}

impl PairModel {
    /// Returns false when the observation was rejected by the outlier gate.
    pub fn push(&mut self, t_from: f64, t_to: f64) -> bool {
        // Forget by count or by time, whichever is faster. Observations do
        // not arrive in clock order (a sync pair is two times half a second
        // apart, and receivers report in any order): no time has passed
        // for one that is older than the newest.
        let lambda = if self.w > 0.0 {
            let dt = (t_from - self.last_a).max(0.0);
            LAMBDA.min((-dt / TAU_S).exp())
        } else {
            LAMBDA
        };
        // Online gate once warm: a wild pair observation is refused, not
        // averaged in. Too many in a row = clock jump = reset.
        if self.usable() {
            let (pred, _) = self.predict_unchecked(t_from);
            let r = t_to - pred;
            let gate = (4.0 * self.msq.sqrt()).max(GATE_FLOOR_S);
            if r.abs() > gate {
                self.rejects += 1;
                if self.rejects >= RESET_AFTER_REJECTS {
                    *self = PairModel::default();
                }
                return false;
            }
            self.rejects = 0;
            // Track residual variance before this observation updates the fit.
            self.msq += (1.0 - lambda) * (r * r - self.msq);
        }
        self.last_a = self.last_a.max(t_from);
        // Welford-with-decay update of centered sums.
        self.w = self.w * lambda + 1.0;
        let da = t_from - self.ma;
        let db = t_to - self.mb;
        let k = 1.0 / self.w;
        self.ma += k * da;
        self.mb += k * db;
        // Central moments decay with the same factor; the (1−k) cross term
        // is the standard Welford correction.
        self.caa = self.caa * lambda + da * (t_from - self.ma);
        self.cab = self.cab * lambda + da * (t_to - self.mb);
        self.n_total += 1;
        // A model that has just become usable has no residuals behind it
        // yet, and a sigma of zero. It starts from YOUNG_SIGMA_S and
        // earns a smaller one.
        if self.msq == 0.0 && self.usable() {
            self.msq = YOUNG_SIGMA_S * YOUNG_SIGMA_S;
        }
        true
    }

    fn predict_unchecked(&self, t_from: f64) -> (f64, f64) {
        let beta = if self.caa > 0.0 {
            self.cab / self.caa
        } else {
            1.0
        };
        let pred = self.mb + beta * (t_from - self.ma);
        // Prediction interval: inflates when the model is young or
        // extrapolates far from the weighted center — the two regimes where
        // km-scale errors hid behind small fit residuals.
        let da = t_from - self.ma;
        let infl = (1.0 + 1.0 / self.w + da * da / self.caa.max(1e-12)).sqrt();
        (pred, self.msq.sqrt() * infl)
    }

    /// True for a model with nothing in it: new, or just reset by the gate.
    pub fn is_empty(&self) -> bool {
        self.n_total == 0
    }

    /// Cheap usability probe (enough weight over enough span).
    pub fn usable(&self) -> bool {
        // caa/w ≈ variance of a; span ≈ a few σ. Require σ_a ≥ MIN_SPAN/4.
        self.w >= MIN_WEIGHT && self.caa / self.w.max(1.0) >= (MIN_SPAN_S / 4.0).powi(2)
    }

    /// Convert a from-clock reading to the to-clock; returns the value and
    /// its prediction sigma.
    pub fn convert(&self, t_from: f64) -> Option<(f64, f64)> {
        if !self.usable() {
            return None;
        }
        let (pred, sigma) = self.predict_unchecked(t_from);
        // Read past its newest observation, the model has had time to
        // wander since.
        let age = (t_from - self.last_a).max(0.0);
        let sigma = sigma.hypot(WANDER_S_PER_S15 * age.powf(1.5));
        if sigma > MAX_PRED_SIGMA_S {
            return None;
        }
        Some((pred, sigma))
    }

    /// (observation count, estimated pairwise offset ppm) for status export
    /// (sync.json, in mlat-server's shape for existing monitoring).
    pub fn status(&self) -> (usize, f64) {
        let beta = if self.caa > 0.0 {
            self.cab / self.caa
        } else {
            1.0
        };
        (self.n_total as usize, (beta - 1.0) * 1e6)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovers_offset_and_drift() {
        // to-clock runs 10 ppm fast with 0.5 ms offset.
        let mut m = PairModel::default();
        let mut young = None;
        for i in 0..120 {
            let t = i as f64 / 2.0;
            m.push(t, 0.0005 + t * (1.0 + 10e-6));
            if young.is_none() {
                young = m.convert(t).map(|c| c.1);
            }
        }
        let (got, _) = m.convert(100.0).unwrap();
        let want = 0.0005 + 100.0 * (1.0 + 10e-6);
        assert!((got - want).abs() < 5e-9, "{got} vs {want}");
        let (_, sigma) = m.convert(60.0).unwrap();
        assert!(sigma < 50e-9, "clean data, small sigma: {sigma}");
        // The moment it became usable it did not claim that yet.
        let young = young.expect("usable within the run");
        assert!(young > 0.4e-6, "a young model's sigma: {young}");
    }

    #[test]
    fn trims_poisoned_observations() {
        // Clean relation + 10% gross outliers once warm: the online gate
        // refuses them, conversion stays ns-accurate. Two observations a
        // second, what one shared aircraft gives a pair.
        let mut m = PairModel::default();
        for i in 0..160 {
            let t = i as f64 / 2.0;
            let poison = if i > 40 && i % 10 == 3 { 2e-6 } else { 0.0 };
            m.push(t, 0.0005 + t * (1.0 + 10e-6) + poison);
        }
        let (got, _) = m.convert(80.0).unwrap();
        let want = 0.0005 + 80.0 * (1.0 + 10e-6);
        assert!(
            (got - want).abs() < 100e-9,
            "residual poison: {} ns",
            (got - want).abs() * 1e9
        );
    }

    #[test]
    fn clock_jump_resets() {
        let mut m = PairModel::default();
        for i in 0..40 {
            let t = i as f64;
            m.push(t, t * (1.0 + 5e-6));
        }
        assert!(m.usable());
        // The to-clock jumps 50 ms: every new obs violates the gate, and
        // after RESET_AFTER_REJECTS the model starts fresh.
        for i in 40..(40 + RESET_AFTER_REJECTS + 1) {
            let t = i as f64;
            m.push(t, 0.050 + t * (1.0 + 5e-6));
        }
        assert!(!m.usable(), "post-jump the pair must relearn, not average");
    }

    /// One shared aircraft, two observations a second, and a to-clock
    /// whose rate drifts 0.002 ppm per second (a crystal following the
    /// room, 7 ppm in an hour): over the 150 s that 300 observations
    /// span, a straight line misses by microseconds at its newest end;
    /// over the last few seconds it does not.
    #[test]
    fn a_thinly_fed_pair_follows_a_drifting_clock() {
        let clock = |t: f64| 0.0005 + t * (1.0 + 10e-6) + 0.5 * 2e-9 * t * t;
        let mut m = PairModel::default();
        let mut refused = 0;
        for i in 0..600 {
            let t = i as f64 / 2.0;
            if !m.push(t, clock(t)) {
                refused += 1;
            }
        }
        assert_eq!(refused, 0, "the gate keeps up with the drift");
        let (got, sigma) = m.convert(300.2).expect("usable");
        let miss = (got - clock(300.2)).abs();
        assert!(miss < 300e-9, "prediction off by {} ns", miss * 1e9);
        assert!(sigma > miss / 4.0, "sigma {sigma} hides a miss of {miss}");
    }

    #[test]
    fn a_model_read_long_after_its_last_observation_says_so() {
        let mut m = PairModel::default();
        for i in 0..120 {
            let t = i as f64 / 2.0;
            m.push(t, t * (1.0 + 5e-6));
        }
        let (_, fresh) = m.convert(60.0).unwrap();
        let (_, later) = m.convert(80.0).unwrap();
        assert!(fresh < 50e-9, "{fresh}");
        assert!(
            later > 300e-9,
            "20 s on, the clock may have wandered: {later}"
        );
        assert!(m.convert(150.0).is_none(), "90 s on it is not a model");
    }

    #[test]
    fn refuses_thin_models() {
        let mut m = PairModel::default();
        m.push(0.0, 0.0);
        m.push(0.1, 0.1);
        assert!(
            m.convert(5.0).is_none(),
            "2 points over 0.1 s is not a model"
        );
    }
}
