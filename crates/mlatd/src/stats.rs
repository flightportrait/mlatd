//! Counters: where traffic and candidate fixes go, by reason.
//!
//! Up to 0.4.9 the statistics line was `solved=` and `rejected=`, and most
//! of what never became a fix was in neither: a frame heard by three
//! receivers, a group whose receivers had no clock model between them, an
//! aircraft with no altitude, a reply format the server did not parse, a
//! fix the output task dropped at a shard border. An operator comparing
//! mlatd with mlat-server on the same traffic (FP-479: 32 aircraft against
//! 292) could not tell which of those it was. Every place a message or a
//! candidate is dropped now counts it under its own name.
//!
//! All counters are cumulative since start. They are printed on the
//! statistics lines and written to `stats.json` in the work dir.

/// One counter set, generated with its merge and its name list so a new
/// counter cannot be added without showing up in the output.
macro_rules! counter_set {
    ($(#[$meta:meta])* $name:ident { $($(#[$fmeta:meta])* $field:ident,)* }) => {
        $(#[$meta])*
        #[derive(Default, Clone, Debug, PartialEq)]
        pub struct $name {
            $($(#[$fmeta])* pub $field: u64,)*
        }
        impl $name {
            #[allow(dead_code)]
            pub fn merge(&mut self, other: &$name) {
                $(self.$field += other.$field;)*
            }
            /// (name, value) in declaration order.
            pub fn fields(&self) -> Vec<(&'static str, u64)> {
                vec![$((stringify!($field), self.$field),)*]
            }
        }
    };
}

counter_set! {
    /// What the receivers sent and what the clock sync made of it.
    Intake {
        /// `sync` messages received.
        sync_msgs,
        /// Sync pairs refused before any clock saw them: not two DF17
        /// airborne positions of one aircraft, even then odd, or a CPR pair
        /// that does not decode.
        sync_invalid,
        /// Pair-clock observations offered to the models (two per sync
        /// message and co-hearing receiver).
        sync_obs,
        /// Observations a warm model's outlier gate refused.
        sync_outliers,
        /// Pair models reset after a run of refused observations (a clock
        /// jump nobody announced).
        pair_resets,
        /// clock_reset / clock_jump messages: every pair model of that
        /// receiver starts over.
        clock_resets,
        /// `mlat` messages received.
        mlat_msgs,
        /// `mlat` messages in a downlink format the server does not use
        /// (by format in `mlat_df_unused`).
        mlat_unused,
        /// `mlat` messages that are not a Mode S frame at all.
        mlat_invalid,
    }
}

counter_set! {
    /// The path from a group of identical frames to a published fix. A
    /// group is one frame as several receivers reported it inside the
    /// grouping window; a cluster is the part of a group that is one
    /// transmission.
    Funnel {
        /// Groups closed.
        groups,
        /// Dropped: one receiver heard it.
        rx1,
        /// Dropped: two receivers heard it.
        rx2,
        /// Three receivers heard it: dropped under --min-receivers 4,
        /// solved as a three-receiver fix otherwise (the `mlat3` set).
        rx3,
        /// Dropped: enough receivers heard it, too few of them have a
        /// usable clock model to the group's reference. Sync starvation
        /// shows here.
        unsynced,
        /// Clusters with too few usable receivers left (the group was two
        /// transmissions, or receivers are quarantined).
        small,
        /// Clusters dropped because the aircraft has reported no altitude.
        no_altitude,
        /// Three receivers: the aircraft's last altitude report is too old
        /// to pin a fix that rests on it.
        alt_stale,
        /// Clusters skipped because the aircraft was solved a moment ago
        /// (solve backoff; not a judgement on the cluster).
        backoff,
        /// Solves attempted.
        solves,
        /// Solver: no convergence, or a fit residual above 3 µs.
        residual,
        /// Solver: degenerate geometry (the normal matrix does not invert).
        singular,
        /// Solver: both sides of a line of receivers fit alike. Three
        /// receivers: two positions fit, both within radio range of all
        /// three, and no track says which.
        ambiguous,
        /// Three receivers: no position that fits is within radio range of
        /// all three.
        out_of_range,
        /// Three receivers: the error the receiver layout and the altitude
        /// uncertainty allow is over the bound.
        geometry,
        /// Rejected: error estimate above 10 km.
        err_ceiling,
        /// Rejected: the accuracy-scaled output rate (a poor fix soon
        /// after a published one).
        throttle,
        /// Rejected: a 4-receiver fix away from where the track puts the
        /// aircraft.
        track_gate,
        /// Rejected: faster than 400 m/s from the last fix.
        speed,
        /// Accepted but not published: a low-confidence fix held back
        /// until its track is established (--hold-back).
        held,
        /// Accepted by the shard (sent to the output task; for ADS-B
        /// self-truth, scored).
        accepted,
    }
}

impl Funnel {
    /// The pre-0.5 `rejected=` figure: solver failures and gate rejections.
    pub fn rejected(&self) -> u64 {
        self.residual
            + self.singular
            + self.ambiguous
            + self.out_of_range
            + self.geometry
            + self.err_ceiling
            + self.throttle
            + self.track_gate
            + self.speed
    }
}

counter_set! {
    /// The output task: what happened to the fixes the shards accepted.
    Output {
        /// Dropped: the solved position lies in another shard's territory.
        territory,
        /// Dropped: another shard published the same aircraft in the same
        /// 100 ms.
        twin,
        /// Published: CSV, SBS, result messages.
        published,
    }
}

/// One shard's counters (and, summed, the process's).
#[derive(Default, Clone, Debug)]
pub struct Counters {
    pub intake: Intake,
    /// `mlat` messages the server does not use, by downlink format.
    pub mlat_df_unused: [u64; 32],
    /// `mlat` messages used, by downlink format.
    pub mlat_df_used: [u64; 32],
    /// Mode S targets, four receivers or more: the fixes that are
    /// published. The group-level counters (groups to unsynced) cover
    /// every Mode S group, whatever its receiver count.
    pub mlat: Funnel,
    /// Mode S targets solved from exactly three receivers, from `small`
    /// on: attempted, each rejection, held, accepted.
    pub mlat3: Funnel,
    /// ADS-B frames multilaterated for self-truth (--self-truth-csv),
    /// and those of them solved from three receivers.
    pub adsb: Funnel,
    pub adsb3: Funnel,
    /// Fixes that found the output queue full (the solver never waits).
    pub queue_full: u64,
    /// Pair-clock models held / usable now (a gauge, not cumulative).
    pub pairs: u64,
    pub pairs_usable: u64,
    /// Live receivers with at least one / at least three usable pair
    /// models now (gauges). A fix needs four receivers that convert to one
    /// of them, so a receiver under three usable peers rarely contributes.
    pub rx_synced: u64,
    pub rx_synced3: u64,
}

impl Counters {
    pub fn merge(&mut self, o: &Counters) {
        self.intake.merge(&o.intake);
        for i in 0..32 {
            self.mlat_df_unused[i] += o.mlat_df_unused[i];
            self.mlat_df_used[i] += o.mlat_df_used[i];
        }
        self.mlat.merge(&o.mlat);
        self.mlat3.merge(&o.mlat3);
        self.adsb.merge(&o.adsb);
        self.adsb3.merge(&o.adsb3);
        self.queue_full += o.queue_full;
        self.pairs += o.pairs;
        self.pairs_usable += o.pairs_usable;
        self.rx_synced += o.rx_synced;
        self.rx_synced3 += o.rx_synced3;
    }

    /// The statistics lines after the first: one per counter set, every
    /// counter by name, zeros included so a line can be diffed against the
    /// last one. `out` is the output task's set (process-wide).
    pub fn lines(&self, out: &Output) -> Vec<String> {
        let kv = |fields: Vec<(&'static str, u64)>| {
            fields
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect::<Vec<_>>()
                .join(" ")
        };
        let by_df = |a: &[u64; 32]| {
            let s: Vec<String> = a
                .iter()
                .enumerate()
                .filter(|(_, n)| **n > 0)
                .map(|(df, n)| format!("df{df}={n}"))
                .collect();
            if s.is_empty() {
                "-".to_string()
            } else {
                s.join(" ")
            }
        };
        let mut lines = vec![
            format!(
                "mlatd: intake {} pairs={} pairs_usable={} rx_synced={} rx_synced3={}",
                kv(self.intake.fields()),
                self.pairs,
                self.pairs_usable,
                self.rx_synced,
                self.rx_synced3
            ),
            format!(
                "mlatd: mlat-frames used: {} unused: {}",
                by_df(&self.mlat_df_used),
                by_df(&self.mlat_df_unused)
            ),
            format!("mlatd: mlat {}", kv(self.mlat.fields())),
        ];
        // The three-receiver sets start at the cluster: their group-level
        // counters are in the lines above and are left out here.
        let from_cluster = |f: &Funnel| {
            let fields = f.fields();
            let at = fields.iter().position(|(k, _)| *k == "small").unwrap_or(0);
            kv(fields[at..].to_vec())
        };
        if self.mlat3 != Funnel::default() {
            lines.push(format!("mlatd: mlat3 {}", from_cluster(&self.mlat3)));
        }
        if self.adsb.groups > 0 {
            lines.push(format!("mlatd: adsb {}", kv(self.adsb.fields())));
        }
        if self.adsb3 != Funnel::default() {
            lines.push(format!("mlatd: adsb3 {}", from_cluster(&self.adsb3)));
        }
        lines.push(format!(
            "mlatd: output {} queue_full={}",
            kv(out.fields()),
            self.queue_full
        ));
        lines
    }

    /// stats.json: the same counters as data.
    pub fn json(&self, out: &Output, receivers: usize) -> serde_json::Value {
        let obj = |fields: Vec<(&'static str, u64)>| {
            serde_json::Value::Object(
                fields
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), serde_json::json!(v)))
                    .collect(),
            )
        };
        let by_df = |a: &[u64; 32]| {
            serde_json::Value::Object(
                a.iter()
                    .enumerate()
                    .filter(|(_, n)| **n > 0)
                    .map(|(df, n)| (format!("df{df}"), serde_json::json!(n)))
                    .collect(),
            )
        };
        serde_json::json!({
            "receivers": receivers,
            "intake": obj(self.intake.fields()),
            "mlat_df_used": by_df(&self.mlat_df_used),
            "mlat_df_unused": by_df(&self.mlat_df_unused),
            "mlat": obj(self.mlat.fields()),
            "mlat3": obj(self.mlat3.fields()),
            "adsb": obj(self.adsb.fields()),
            "adsb3": obj(self.adsb3.fields()),
            "output": obj(out.fields()),
            "queue_full": self.queue_full,
            "pairs": self.pairs,
            "pairs_usable": self.pairs_usable,
            "rx_synced": self.rx_synced,
            "rx_synced3": self.rx_synced3,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_counter_is_named_on_its_line_and_in_the_json() {
        let mut c = Counters::default();
        c.mlat.rx3 = 7;
        c.mlat.groups = 9;
        c.intake.mlat_unused = 3;
        c.mlat_df_unused[0] = 2;
        c.mlat_df_unused[21] = 1;
        let out = Output {
            territory: 4,
            ..Default::default()
        };
        let lines = c.lines(&out).join("\n");
        for (name, _) in c.mlat.fields() {
            assert!(lines.contains(&format!(" {name}=")), "{name} missing");
        }
        assert!(lines.contains("rx3=7"));
        assert!(lines.contains("unused: df0=2 df21=1"));
        assert!(lines.contains("territory=4"));
        assert!(!lines.contains("mlatd: adsb"), "no self-truth, no line");
        let j = c.json(&out, 5);
        assert_eq!(j["mlat"]["rx3"], 7);
        assert_eq!(j["mlat_df_unused"]["df21"], 1);
        assert_eq!(j["output"]["territory"], 4);
    }

    #[test]
    fn three_receiver_fixes_have_a_line_of_their_own() {
        let mut c = Counters::default();
        let out = Output::default();
        assert!(!c.lines(&out).join("\n").contains("mlat3"), "nothing yet");
        c.mlat3.solves = 5;
        c.mlat3.geometry = 2;
        c.mlat3.ambiguous = 1;
        c.mlat3.held = 1;
        c.mlat3.accepted = 1;
        let lines = c.lines(&out);
        let line = lines
            .iter()
            .find(|l| l.starts_with("mlatd: mlat3 "))
            .expect("the line");
        // From the cluster on: the group counters are on the mlat line.
        assert!(line.starts_with("mlatd: mlat3 small=0 "), "{line}");
        assert!(line.contains(" solves=5 ") && line.contains(" geometry=2 "));
        assert!(line.ends_with(" held=1 accepted=1"));
        assert_eq!(c.mlat3.rejected(), 3);
        assert_eq!(c.json(&out, 0)["mlat3"]["geometry"], 2);
    }

    #[test]
    fn shards_sum() {
        let mut a = Counters::default();
        a.mlat.accepted = 2;
        a.pairs = 10;
        let mut b = Counters::default();
        b.mlat.accepted = 3;
        b.mlat.throttle = 1;
        b.pairs = 5;
        a.merge(&b);
        assert_eq!((a.mlat.accepted, a.mlat.throttle, a.pairs), (5, 1, 15));
        assert_eq!(a.mlat.rejected(), 1);
    }
}
