# Running mlatd beside your mlat-server

A trial does not replace anything. mlatd runs as a second MLAT server on a
different port; feeders add one extra output and keep feeding everything
they already feed. Rollback is one container stop.

## 1. Start mlatd

```sh
git clone https://github.com/flightportrait/mlatd && cd mlatd
docker build -t mlatd .
docker run -d --name mlatd -v $PWD/work:/work \
    -p <bind-ip>:31090:31090 -p 127.0.0.1:31003:31003 mlatd \
    --client-listen 0.0.0.0:31090 \
    --basestation-listen 0.0.0.0:31003 \
    --work-dir /work \
    --self-truth-csv /work/selftruth.csv
```

The client port receives receiver coordinates; bind it the same way you
bind your mlat-server port. Memory: expect tens of megabytes; one instance
handles the whole network (internal geographic shards, `--shards` auto).

## 2. Point feeders at it

Each participating feeder adds one line (ultrafeeder syntax):

```
mlat,<your-host>,31090,uuid=<station-uuid>
```

Any mlat-client version works; the wire protocol, selective traffic, and
zlib2 compression (both directions) are the same as mlat-server's. Four
or more feeders with overlapping coverage produce positions.

## 3. What to watch

- Stdout: the statistics lines every 15 s. The first is
  `rx= sync_obs= solved= rejected=`; the others count every dropped
  message and candidate fix by reason (README, Statistics), and
  `work/stats.json` holds the same counters. If mlatd tracks fewer
  aircraft than your mlat-server, these lines say where they went:
  send them with the report.
- `work/sync.json`, `work/clients.json`, `work/aircraft.json`:
  mlat-server's formats; existing dashboards read them unchanged.
- The SBS port (31003): feed it to a readsb instance the same way you
  ingest mlat-server results (`--net-connector=<host>,31003,sbs_in_mlat`),
  or have mlatd push with `--basestation-connect` instead.
- `work/selftruth.csv`: mlatd also multilaterates ADS-B aircraft and
  compares each fix with the position the aircraft transmitted. This is
  live accuracy measurement without ground truth
  (rows: t,icao,err_m,est_m,n). Each fix is scored against the position
  its own frame carries. Up to 0.4.9 it was scored against the newest
  position the aircraft had broadcast by the time the fix was solved,
  up to a second later, so `err_m` read high by the distance flown
  (reported p50 131 m where external truth measured 92 m), and `est_m`
  read low on noisy clocks. On the bench `est_m` now has a median 1.0
  to 1.3 times that of the true error.

## 4. The rigorous comparison, when you want it

[mlat-bench](https://github.com/yoanntlm/mlat-bench) replays identical
traffic to two servers and scores both. Its `record` subcommand is a
transparent proxy: feeders connect to it, it forwards to your existing
mlat-server unchanged and writes a capture. `replay` then feeds that
capture to your mlat-server and to mlatd; `score` and `diff` compare.
Ten minutes of traffic decides. Before sharing a capture with anyone,
run `fuzz` on it: receiver coordinates identify homes.

A replayed recording contains only the traffic your mlat-server asked
the clients for; mlatd's own requests go unanswered (README, Replaying a
recording). The replay is fair for Mode S aircraft and understates
mlatd's clock sync. The live side-by-side above has no such limit.

## Known gaps

UDP transport and a separate filtered-basestation port are not implemented; results return to clients in the "old" format only (with velocity keys).
If the trial needs one of these, say so.
