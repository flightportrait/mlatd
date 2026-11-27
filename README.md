# mlatd

mlatd is an MLAT server for Mode S multilateration. It implements the
wire protocol of [mlat-client]. It is a compatible replacement for
[wiedehopf/mlat-server]: the handshake, the compression modes, the
selective traffic, the result messages, the `sync.json` file, and the
flag names are the same. The server is one Rust binary.

Status: pre-release. We benchmark mlatd against mlat-server with
replayed real traffic in [mlat-bench]. There is no long production
deployment yet.

[mlat-client]: https://github.com/mutability/mlat-client
[wiedehopf/mlat-server]: https://github.com/wiedehopf/mlat-server
[mlat-bench]: https://github.com/yoanntlm/mlat-bench

## Design

The server asks each receiver for every aircraft it offers (mlat-server
caps sync at 15 ADS-B aircraft per receiver; mlatd can, off by default).
The server puts each receiver in a geographic shard. Each shard is one
task. A shard owns its receivers, its clock pairs, and its aircraft.
Shards do not share memory. Clock synchronization is an online
regression for each receiver pair that forgets by observation count and
by time (8 s), so a pair fed by a single shared aircraft still follows a
wandering crystal; the state for each pair has a constant size. A gate
rejects bad synchronization data. After repeated rejections, the server
resets the pair. This corrects clock jumps. A receiver with no clock
model to the reference is converted through any one receiver that has
both. The solver does Gauss-Newton iteration on (lat, lon, t) at the
altitude the aircraft reports, from three receivers or more (Three-receiver
fixes, below). The
published error estimate comes from the solution covariance, scaled by
how the receivers in the fix have been fitting against their stated
timing errors. Each aircraft has a fitted track: it gates 4-receiver
fixes, gives the outputs ground speed and track, and decides when a
low-confidence fix is held back (`--hold-back`).
Each cluster of receivers elects its own reference receiver. The
partition adapts to density (crowded cells subdivide, with a 2° floor),
and each fix is published by exactly the shard that owns the solved
position.

## Run

Without Docker: download the static Linux binary for your CPU from the
[latest release](https://github.com/flightportrait/mlatd/releases)
(x86_64 or aarch64), put it at `/usr/local/bin/mlatd`, and use
`mlatd.service.example` as the systemd unit. Or build from source with
`cargo build --release -p mlatd` (the binary lands in `target/release/`).

With Docker:

```sh
docker build -t mlatd .
docker run --rm -p 31090:31090 mlatd \
    --client-listen 0.0.0.0:31090 --basestation-listen 0.0.0.0:31003
```

Add this line to the feeder configuration (readsb or ultrafeeder):

```
mlat,<host>,31090,uuid=<station-uuid>
```

The uuid is what tells one feeder from another. Two feeders that share a
user name (the install defaults collide: "Home") are both served when they
carry their own uuid; the second appears as `<name>-<uuid head>`. A
feeder's reconnect replaces its previous connection at once. Without a
uuid, a second connection under a live name is refused, as mlat-server
refuses it, and told to retry in 160 s; a connection quiet for 150 s is
replaced.

Results reach readsb either way: readsb pulls from the SBS port
(`--net-connector=<mlatd-host>,31003,sbs_in_mlat`, which tags the
positions as MLAT), or mlatd pushes to readsb with
`--basestation-connect <readsb-host>:<port>`, as mlat-server does.

Use `compose.example.yml` to run mlatd as a service. The client port
receives receiver coordinates. Bind the port to a private interface.

## Flags

| flag | default | |
|---|---|---|
| `--client-listen` | — | mlat-client port; `[host:]port`; a bare port binds 0.0.0.0 |
| `--basestation-listen` | off | SBS/BaseStation output; readsb pulls it with `--net-connector=<host>,<port>,sbs_in_mlat` |
| `--basestation-connect` | off | SBS/BaseStation output pushed to a `host:port` (a readsb `--net-sbs-in-port`), with reconnect; may repeat |
| `--work-dir` | off | writes `sync.json`, `clients.json`, `aircraft.json` (mlat-server formats) and `partition.json` (the shard map as data) every 15 s, and `stats.json` (every counter, see Statistics) every 10 s |
| `--status-interval` | 15 | seconds between statistics lines on stdout (see Statistics); -1 disables |
| `--min-receivers` | 3 | 3: a frame three receivers heard is solved at the altitude the aircraft reports (see Three-receiver fixes); 4: only four or more |
| `--hold-back` | `track` | `track`: a fix from four receivers is published only once the aircraft's fixes line up into a track (see Outputs); `off`: every accepted fix is published, as in 0.4 |
| `--write-csv` | off | results CSV, mlat-server column format |
| `--self-truth-csv` | off | also multilaterates ADS-B frames and scores each fix against the position the aircraft transmitted |
| `--shards` | auto (cores−2) | number of geographic shards in the process |
| `--shard-cell-deg` / `--shard-cap` | 5.0 / 64 | base partition cell size and shard receiver capacity; dense cells subdivide on their own — overrides, not tuning knobs |
| `--no-client-results` | off | refuse `return_results`: results go only to the SBS output and CSVs, never back to clients |
| `--sync-aircraft-per-receiver` | 0 (unlimited) | ADS-B aircraft a receiver keeps sending sync pairs for (mlat-server caps at 15); Mode-S targets are never capped; a relief valve for a saturated uplink |
| `--write-filtered-csv` | off | alpha-beta-smoothed results (experimental) |
| `--time-scale` / `--group-window-ms` | 1 / 900 | bench-replay support; do not change in production |

## Outputs

Every published fix goes to the SBS output, the results CSV and, for the
receivers that heard it, back to the clients.

**Speed, track and vertical rate.** Each aircraft's accepted fixes are
fitted with a straight line (the last 10 s, or the last 20 s when 10 s do
not pin the velocity). When at least three fixes over 2 s lie on one line
at a speed an aircraft flies, the track is established; when the fit
knows the velocity to 15 m/s, the fix carries it. The vertical rate is
the slope of the altitudes the aircraft itself reported over the last
20 s (at least 8 s of them).

- SBS: `MSG,3` lines in mlat-server's layout, which readsb reads with
  `sbs_in_mlat`. Field 12 is the altitude (ft), 13 the ground speed
  (kt), 14 the track (degrees), 15 and 16 latitude and longitude, 17 the
  vertical rate (ft/min). Speed, track and vertical rate are whole
  numbers and stay empty until they are known.
- Result messages: the "old" format, plus `nsvel` and `ewvel` (kt) and
  `vrate` (ft/min) when known. mlat-client reads these keys in either
  format and puts them in its own SBS and Beast outputs.
- CSV: mlat-server's columns. With a track, the row continues in
  mlat-server's Kalman layout: fitted latitude and longitude, altitude,
  heading, speed (kt), vertical rate, error of the fitted position (m).
- `aircraft.json`: `heading` and `speed` come from the same track, and
  `mlat_kalman_count` counts the fixes published with a velocity.

**Holding back (`--hold-back track`, the default).** A fix solved from
four receivers has one spare equation, and the first such fix of an
aircraft has no track to agree with: nothing vouches for it. It is held
back, not discarded: it starts the track, and the aircraft's fixes are
published from the moment they line up. Fixes from five or more
receivers are never held. This is what mlat-server's
filtered output does with a fix that has no spare measurement and no
valid Kalman filter. A fix from three receivers is held this way
whatever the flag says. The
price is measured on the bench's field scenario: 7 % of the fixes are
held, about 11 % of the held ones are more than 1 km out against 1.4 %
of the published ones, and the median aircraft appears 20 s later.
`--hold-back off` publishes everything that passes the other gates.

The error estimate in the CSV (`err`) and in `selftruth.csv` (`est_m`)
is meant to be honest: on the bench its median reads 1.0 to 1.3 times
the true median error, on clean clocks and on wandering ones.

## Statistics

Every `--status-interval` seconds mlatd prints one line per group of
counters; `stats.json` in the work dir holds the same numbers. All
counters are cumulative since start. To find out why an aircraft another
server tracks is missing here, these are the lines to read.

```
mlatd: rx=61 sync_obs=80706 solved=3135 rejected=4345
mlatd: intake sync_msgs=… sync_invalid=… sync_obs=… sync_outliers=… pair_resets=… clock_resets=… mlat_msgs=… mlat_unused=… mlat_invalid=… pairs=… pairs_usable=… rx_synced=… rx_synced3=…
mlatd: mlat-frames used: df0=… df4=… df11=… unused: df18=…
mlatd: mlat groups=… rx1=… rx2=… rx3=… unsynced=… small=… no_altitude=… alt_stale=… backoff=… solves=… residual=… singular=… ambiguous=… out_of_range=… geometry=… err_ceiling=… throttle=… track_gate=… speed=… held=… accepted=…
mlatd: mlat3 small=… … accepted=… (the same counters for fixes from exactly three receivers)
mlatd: adsb groups=… and adsb3 … (the same for ADS-B frames, with --self-truth-csv)
mlatd: output territory=… twin=… published=… queue_full=…
```

The first line is the one 0.4 printed: `solved` is the Mode S fixes the
shards accepted, `rejected` the solver failures and gate rejections,
ADS-B self-truth candidates included.

`intake` is what the receivers sent. `sync_outliers` are sync
observations a warm clock model refused, `pair_resets` models that
started over after eight refusals in a row, `clock_resets` the
`clock_reset` and `clock_jump` messages of the clients. `pairs_usable`
of `pairs` clock models can convert a timestamp now; `rx_synced3`
receivers have three or more usable models, which is about what a
receiver needs to take part in a fix.

`mlat-frames` counts `mlat` messages by downlink format. mlatd uses DF
0, 4, 5, 11, 16, 20 and 21, everything mlat-client forwards (DF17 is the
even frame of each sync pair, with `--self-truth-csv`).

`mlat` follows a group of identical frames, one per transmission and
receiver, to a fix. In order:

| counter | the group or fix was dropped because |
|---|---|
| `rx1` `rx2` `rx3` | one, two or three receivers heard the frame (`rx3` is dropped only under `--min-receivers 4`) |
| `unsynced` | enough receivers heard it, too few of them have a clock model to the group's reference: sync starvation shows here |
| `small` | the group was several transmissions (identical DF11 squitters), or receivers are quarantined, and too few remain for one transmission |
| `no_altitude` | the aircraft has reported no altitude (it sent DF5, DF11 or DF21 only, or its altitude is metric) |
| `alt_stale` | three receivers: the last altitude report is over 10 s old |
| `backoff` | the aircraft was solved less than 0.4 s ago |
| `residual` | the solver did not converge, or the fit residual is over 3 µs |
| `singular` | degenerate geometry |
| `ambiguous` | the receivers are in a line and both sides of it fit alike; three receivers: two positions fit, both in radio range, and no track says which |
| `out_of_range` | three receivers: no position that fits is within radio range of all three |
| `geometry` | three receivers: the error the layout and the altitude allow is over 300 m |
| `err_ceiling` | the error estimate is over 10 km |
| `throttle` | a poor fix soon after a published one: the worse the estimate, the longer the wait (mlat-server's rule) |
| `track_gate` | a 4-receiver fix away from where the track puts the aircraft |
| `speed` | faster than 400 m/s from the last fix |
| `held` | accepted, held back by `--hold-back` |

`accepted` fixes go to the output task, which drops a fix whose position
lies in another shard's territory (`territory`) or that another shard
published in the same 100 ms (`twin`), and publishes the rest.

### Three-receiver fixes

A frame three receivers heard is solved at the altitude the aircraft
reports, as mlat-server does (`--min-receivers 3`, the default; 4 turns
it off). Three arrival times and an altitude determine a position
exactly: there is no residual to judge it by, and often a second
position fits just as well. So such a fix is published only when
everything else that can be checked agrees:

- the aircraft reported an altitude in the last 10 s (`alt_stale`);
- of the positions that fit, exactly one is within radio range of all
  three receivers, or exactly one agrees with the aircraft's track
  (`out_of_range`, `ambiguous`);
- the error the receiver layout, the receivers' timing and the altitude
  allow is under 300 m (`geometry`). The altitude part: an aircraft
  reports pressure altitude, the solve needs height above the ellipsoid,
  and the two differ with the weather and the geoid. 150 m (1σ) is
  assumed and its effect on each fix is computed by solving again that
  much higher: a few tens of metres for an aircraft seen from the side,
  hundreds as it nears the overhead of a line between two receivers;
- it passes the rate, track and speed gates with that bound as its error;
- the aircraft's fixes line up into a track: a three-receiver fix is
  held until then, with `--hold-back off` too.

It never takes the place of a better fix: it is not attempted for 2 s
after a fix from four receivers or more. The fix carries its receiver
count (CSV columns 9 and 10, `nstations` in result messages) and the
bound as its error estimate, so a consumer can filter.

Measured on the bench's field scenario, on against off: 29 aircraft
against 28, 3,637 fixes against 3,343, coverage 24.5 % against 23.1 %,
fixes over 1 km out 1.65 % against 1.73 %, no gross error. The 290
three-receiver fixes have a median error of 125 m and 0.7 % of them are
over 1 km out. The bound is what keeps that share down, and it is also
why only 2 of the 10 aircraft that just three receivers hear are
tracked: half the three-receiver solves are refused by it and a quarter
are ambiguous. Under a bound of 1000 m four more aircraft appear and
2.8 % of the three-receiver fixes are over 1 km out. The other bench
scenarios are unchanged (their aircraft are heard by more receivers).
The bench reports true altitude, so the altitude term is not exercised
by these numbers.

### Replaying a recording

A recording of mlat-client traffic made in front of another server holds
only what that server asked the clients for: selective traffic is the
request channel, and a replayed client cannot answer mlatd's
`start_sending`. For Mode S aircraft the recording has what the other
server needed to track them. For sync it has the ADS-B aircraft that
server chose (mlat-server: at most 15 per receiver), which is less than
mlatd asks a live client for. A replay therefore understates mlatd's
clock sync; `unsynced`, `pairs_usable` and `rx_synced3` show by how
much. Run the comparison live (docs/TRIAL.md) to remove the effect.

## Compatibility

These functions are tested against real mlat-client releases from
0.2.13 (the original) to 0.4.2 (the maintained fork), end to end:
the JSON handshake with `compress` none, zlib, and zlib2; selective
traffic; sync and mlat messages for all documented clock types; result
return; SBS output; `sync.json`, `clients.json`, `aircraft.json`; the
mlat-server flag aliases.

The server also emits the per-receiver stats push (`return_stats`),
which mlat-client turns into its `--stats-json` file.

mlatd reads every reply an mlat-client forwards for multilateration
(DF 0, 4, 5, 11, 16, 20, 21), altitudes in the 25 ft and the 100 ft
Gillham form, and the clock frequency a client reports with
`clock_reset` when its decoder changes mode (a Radarcape behind a client
configured for another input type).

These functions are not implemented: UDP transport, a separate
filtered-basestation port (the one SBS output carries speed and track
and holds back as the filtered output does), Mode A/C.

To migrate from mlat-server, read [docs/MIGRATION.md](docs/MIGRATION.md).

## Roadmap

- On request: UDP transport, the filtered-basestation listener,
  `--status-interval`.

## Development

We develop mlatd against [mlat-bench], a replay harness that scores a
server's output against known ground truth over the real wire
protocol. The benchmark results and the method are in that repository.
The `crates/` directory here is a copy published from that workspace;
the packaging and the documentation are written in this repository.

## Credit

mlatd exists because of the work of Oliver Jowett (mutability), who
designed the MLAT protocol and wrote the original [mlat-server] and
[mlat-client], and of wiedehopf, who maintains the fork that the open
ADS-B networks run today. The wire protocol, the clock-type table, and
some estimation heuristics in mlatd follow the behavior of their
software and its decade of production tuning.

[mlat-server]: https://github.com/mutability/mlat-server

## License

- `crates/mlatd`, the server: **AGPL-3.0-or-later**
  ([LICENSE-AGPL](LICENSE-AGPL)). This is the license of mlat-server.
  You can run and change the software freely. If you serve a changed
  mlatd to users on a network, you must give them the changed source.
- `crates/mb-core`, `crates/mb-modes`, `crates/mb-proto` — geodesy,
  Mode S encoding, the wire protocol: **MIT**
  ([LICENSE-MIT](LICENSE-MIT)).
