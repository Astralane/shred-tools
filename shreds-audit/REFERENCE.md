# shred-audit — full reference

For the tech team. End users: see [README.md](README.md) for the short version.


Find out which of your Solana shred providers is fastest — and prove that every
shred they send you is genuinely signed by the slot leader.

You run `shred-audit` on your own machine and point one or more providers at it
(each on its own UDP port, or sharing one and told apart by source IP). It listens, times every
packet the instant it arrives, checks each shred's signature, and writes a `.zip`
report you can open in any Parquet tool to compare providers side by side.

Everything is measured from **one machine's clock**, so comparing two providers
is an exact subtraction — no baseline provider, no clock skew to correct for.

<details>
<summary><b>⚠️ Never built a Rust project? Start here — clean machine to a finished report, about ten minutes.</b></summary>

Nothing below assumes you have used Rust before. Copy each block in order. The
one prerequisite is a Linux machine your providers send shreds to (or can start
sending to).

**1. Install Rust**

```sh
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"
```

The second line puts `cargo` on the `PATH` of this shell; shells you open later
pick it up on their own.

**2. Get the code and build it**

```sh
git clone https://github.com/Astralane/shred-tools.git
cd shred-tools/shreds-audit
cargo build --release
```

The first build takes 5–15 minutes — it compiles the Solana crates from source.
It is finished when you see a line starting with `Finished`. Warnings scrolling
past are normal; only a line starting with `error:` means it failed.

**3. Write the config**

```sh
cp config.example.yaml config.yaml
```

Open `config.yaml` in any editor. Two things need to match your setup:

- `providers` — one entry per provider: a name you choose, and the port that
  provider sends to. The tool listens on every provider port; there is no separate
  port list. The gRPC entries (`type: deshred` and `type: geyser`) point at placeholder
  URLs, so delete them unless you have those feeds.

Everything else in the example is optional and set to its default. For two providers on ports 20001 and 20002 this is the whole
file:

```yaml
rpc_url: "https://api.mainnet-beta.solana.com"
providers:
  - name: alpha
    type: shred
    port: 20001
  - name: beta
    type: shred
    port: 20002
```

Then give each provider this machine's public IP and the port that belongs to
them, and allow those UDP ports in your firewall or security group.

**4. Let the kernel keep the packets**

```sh
sudo sysctl -w net.core.rmem_max=67108864
```

Once per machine. Skip it and the kernel quietly drops packets under load — the
report flags this, but a flagged run is one you have to repeat. Details in
[One-time host tuning](#one-time-host-tuning-please-do-this).

**5. Run it for two minutes**

```sh
./target/release/shred-audit --config config.yaml --duration-secs 120
```

A dashboard comes up and the tool stops on its own after 120 seconds. Two
minutes is enough data to compare providers; a longer `--duration-secs` narrows
the numbers further.

Glance at the dashboard in the first few seconds — every provider should be
showing packets. One sitting at zero isn't reaching you: check its port and the
firewall rather than waiting out the run.

**6. Send the file**

The run leaves one archive in `out/`:

```sh
ls out/*.zip
```

Send that `shred-audit-<timestamp>.zip` to the Astralane team — it is
the whole result, however long the run was. Inside are the timing tables and, per
10-minute part, a `manifest.json` describing it: provider names and IPs, counts and timings. `shreds.parquet` also has the IP your
server received each shred on. Your server's name, RPC address, tokens and `config.yaml` are not
included.

</details>

## What you get, per provider

- **winrate** — how often it delivered a usable set *first*.
- **decode delay** — how far behind the fastest provider it was (0 = it was the
  fastest).
- **bad-signature rate** — how often it sent the leader's real data but with a
  broken proof (unusable, but not tampered with).
- **bad-data rate** — how often it sent data the leader never signed. This is a
  trust signal, not a speed one — a provider should never do this.

The winner on any set is the one that made the data *usable* first (`decode_ns`),
not merely the first to send a byte — a provider can win the first-packet race
with a slow trickle and still lose the race that matters.

## Install

A recent [Rust toolchain](https://rustup.rs/) and nothing else — the build brings
its own `protoc`. `cargo build --release` (or `make release`) puts the binary at
`target/release/shred-audit`. The first build compiles a large Solana dependency
and is slow; later ones are quick.

## Run

```sh
./target/release/shred-audit --config config.yaml
```

A live dashboard comparing your providers. A report archive is written on exit —
Ctrl-C, or `--duration-secs` running out — and on every rotation.

### One-time host tuning (please do this)

Linux ships with a tiny network receive buffer. Under a burst the kernel throws
packets away *before this tool can see them* — and that would look like your
provider dropped them. Raise the limit once:

```sh
sudo sysctl -w net.core.rmem_max=67108864
```

shred-audit counts any packets the kernel dropped on it (`udp_kernel_dropped` in
the report) and never blames a provider for them. **If that number isn't zero,
your machine was overloaded — reduce load and re-capture before trusting the
results.**

### Flags

| flag | what it does |
|---|---|
| `--config <path>` | your YAML config (default `config.yaml`) |
| `--duration-secs <n>` | stop after `n` seconds (`0` = run until Ctrl-C) |
| `--no-tui` | turn off the live dashboard, print a status line instead |
| `--dump-shreds` | also record every individual shred — **very large**, off by default |
| `--dump-txns` | also record every transaction arrival per source — **very large**, off by default |
| `--live` | keep refreshing `out/live.zip` for an external live viewer to poll |

## Configure

Copy the example and edit it:

```sh
cp config.example.yaml config.yaml
```

The example file lists every setting with its default value. The core of
it is: give each provider the UDP port it sends to. The tool listens on each
distinct port once. Providers that share a port are told apart by `ips`.

```yaml
rpc_url: "https://api.mainnet-beta.solana.com"   # only used to look up who the leader is

providers:
  - name: alpha
    type: shred
    port: 20001                # anything arriving on this port
  - name: beta
    type: shred
    port: 20002
    ips: ["203.0.113.7"]       # only this sender on this port
  - name: gamma
    type: shred
    port: 20002
    ips: ["203.0.113.8"]       # another sender sharing the same port

output_dir: "./out"            # where reports are written
rotate_secs: 600               # seal a part every N seconds; all parts end up in one file at exit
```

Match by port alone only when the port has a single sender. If several machines
send to one port (a relay fanning out the same stream, say), a port-only provider
mixes them all and wins whenever any of them is first; the tool warns about it in
the log and the manifest notes, naming the IPs. Add `ips:` to keep only the
provider's own sender, and list the other senders as providers of their own.

Each shred provider must set `port` — the tool refuses to start on a
config that could silently drop traffic, so you find mistakes immediately rather
than in the numbers.

> **Keep your `config.yaml` private.** It can contain gRPC auth tokens. Only
> `config.example.yaml` is meant to be shared; `config.yaml` is gitignored.

### Optional: also compare against a gRPC feed

Providers with `type: deshred` or `type: geyser` are gRPC feeds. The tool races them and your
shred streams by transaction arrival time, and reports which one delivered each transaction
first. `deshred` uses the pre-execution `SubscribeDeshred` API, `geyser` the standard
post-execution transaction subscription:

```yaml
providers:
  - name: early-deshred
    type: deshred
    url: "https://deshred.example.com:443"

  - name: regular-geyser
    type: geyser
    url: "https://grpc.example.com:443"
    commitment: processed   # processed | confirmed | finalized
```

Without a `type`, a provider is `shred`. Older configs with a separate `grpc_sources` block
(`mode: transactions` or `mode: deshred`) still work.

`SubscribeDeshred` reports transactions reconstructed from shreds before
execution, so it has no commitment or transaction-status metadata. Do not set
`commitment` on a `deshred` source. Both modes are matched to locally
reconstructed transactions by `transaction.signatures[0]`. The local
reconstruction only uses shreds proven leader-signed (a valid merkle proof and a
signature that verifies against a known leader), so invalid shreds a provider
sends never reach its transactions; they are counted in the raw-shred stats
instead. Shreds whose slot leader is unknown are unverifiable and are left out
too.

The reconstruction is real — Reed-Solomon recovery, deshredding and entry
deserialization per provider — and every failure is counted per provider in
`provider_shreds` (and summed in `counters`):

| field | meaning |
|---|---|
| `deshred_fed` | authenticated shreds handed to the provider's reconstruction |
| `deshred_dropped` | authenticated shreds dropped because the deshred queue was full — **our** loss, not the provider's |
| `deshred_parse_errors` | verified shreds agave would not parse |
| `deshred_recovery_errors` | failed Reed-Solomon recovery attempts |
| `deshred_decode_errors` | complete data sets that would not deshred into entries |
| `deshred_data_sets` | data sets decoded successfully |

The two modes stay distinguishable everywhere they are reported. In the manifest
and the dashboard each source carries a `kind` — `shreds` for the local shred
reconstruction, `grpc` for a post-execution subscription, `grpc-deshred` for a
pre-execution one — and the ping rows use the same vocabulary, so a deshred
endpoint is never reported as a plain gRPC one. Keep `kind` in view when reading
winrates: a pre-execution feed is timed before execution and a post-execution
subscription after it, so the two are not racing on equal terms.

#### Is any of it real? — the onchain audit

Winning a race proves a source was *fast*, not that it was *right*. A feed that
drops half a block, repeats itself, or invents transactions outright wins exactly
the same races as one that relays the leader's block faithfully — and a
pre-execution `deshred` feed carries no proof of anything at all.

So whenever the comparison is running, shred-audit also audits it against the
chain. Every `onchain_sample_secs` (default 5) it picks one recent slot, asks an
RPC node for that block's signatures with `getBlock`, and diffs them against what
every source delivered for that slot:

| | |
|---|---|
| `onchain_missed` | in the block, this source never delivered it |
| `onchain_corrupted` | this source delivered it, the block does not contain it |
| `onchain_duplicated` | delivered more than once for the same slot |
| `onchain_bad_pct` | all three, over the transactions in the sampled blocks |

`onchain_bad_pct` is the **`bad sigs`** column in the dashboard, and every count
lands in the manifest. It is the only number here that says whether a source's
transactions exist.

Two things to know before you read it:

- **It samples.** One slot every 5 s against ~2.5 produced a second — roughly one
  slot in twelve. The rates converge over a capture of any length; the raw counts
  are over sampled slots only, so compare sources on the percentage, never on
  `onchain_bad`.
- **Each sample is a `getBlock` call.** A public endpoint will rate-limit it.
  Point `onchain_rpc_url` at your own node (or raise `onchain_sample_secs`), and
  check `onchain_rpc_errors` in the manifest before trusting a run.

A source is only scored on a slot it delivered *something* for; slots it was
absent for are counted separately (`onchain_slots_absent`) and never scored, so a
feed that was merely disconnected is never reported as one that corrupted a
block. A `finalized` subscription lags past the sampling window and will show up
this way — use `processed` if you want it audited.

Some `onchain_corrupted` is expected and honest: a pre-execution deshred feed
reports transactions that may never land, and a `processed` subscription can
deliver from a fork that lost. Read it next to `onchain_missed` before calling it
fabrication. Set `onchain_verify: false` to turn the whole thing off.

Sources that rotate filters (next section) deliver a filtered subset of every
block by design, so they are left out of this audit and judged by the filter
audit instead.

#### Do the filters work? — filter rotation

A gRPC source with `rotate: true` rotates through **filter bundles**: one bundle per
window of 30–60 s (random), each on a fresh subscription, cycling through every
bundle in shuffled order. A bundle is several named filters in one request —
exactly what a client sends — so the server also has to tag each update with
the names of every filter it matched. The built-in bundles cover every filter
field (`vote`, `account_include`, `account_exclude`, `account_required`, and
`failed` on post-execution feeds), include through **lookup-table** addresses
(USDC / wSOL mints), overlapping filters, filters combined with AND, an
unfiltered `all`, and a `never` filter on a key nobody uses, which must stay
silent.

Each window is checked two ways:

| check | coverage | what it catches |
|---|---|---|
| **tags** — each filter re-evaluated on the delivered transaction vs the update's `filters` list | every delivery | `tag_false_positive` (tagged, filter rejects it), `tag_missing` (filter accepts it, no tag), `vote_flag_mismatch` (server `is_vote` vs agave's simple-vote rule) |
| **chain** — every slot with `slot % sample_every_slots == 0` (default 10) that the window fully covered, vs the confirmed block from a full `getBlock` | sampled slots | `missed` (block txs the filter accepts, not delivered with its tag), `extra_in_block` (delivered with the tag, filter rejects it), `extra_not_in_block` (not in the confirmed block: forks, stale, fabricated) |

A slot counts only if the subscription was live for all of it (a couple of slots
after subscribing, and before the last slot the window delivered), so switching
filters never reads as a miss. One `getBlock` per sampled slot is shared by all
sources — about one call every 4 s.

`missed`, `extra_in_block` and the tag errors should be zero; the violation
table keeps up to 25 example signatures per window, filter and kind, each with
the clause that matched or failed (including whether a key came from a lookup
table). Latency is also recorded per window: the race against every other
source, the signed difference to the fastest **shred** provider for the same
transaction, and receive time minus the server's `created_at`.

Point the audit at a provider with a key rather than a public node — switching
provider is one field:

```yaml
rpc:
  provider: shyft          # generic | shyft | helius | triton
  token: your-api-key     # never logged or stored; `env:NAME` reads it from $NAME
```

Shyft leaves vote transactions out of `getBlock`. With `provider: shyft` both the
onchain and the filter audit exclude votes on the source side too, so they compare
non-vote transactions only; the startup log and the manifest notes say so.

Without `rotate: true` a source keeps one unfiltered subscription for the whole run (a stable
latency baseline next to the rotating ones). `filter_rotation.enabled: false` turns rotation
off everywhere.

#### Running it forever: Postgres + Grafana

```sh
docker compose up -d                                  # postgres + grafana + the collector + one zip
```

To run the collector natively instead, start only the stack:

```sh
docker compose up -d grafana                          # also starts postgres
cargo run --release -- --config config.yaml --export postgres --no-tui
```

The Docker image runs with `--export both --dump-shreds --dump-txns`: Postgres gets everything for
as long as it runs, and the first `rotate_secs` (10 minutes) also land in `out/` as one zip with
every shred and transaction. The zip stops there so it can't fill the disk. Each start of the
`audit` container records a new one. `--export postgres` turns the zip off.

The stack's Postgres listens on `127.0.0.1:5432` (`$POSTGRES_PORT` changes the port, and
`$GRAFANA_PORT` does the same for Grafana; user `postgres`, password
`postgres`, database `shred_audit`). `$DATABASE_URL` overrides
`export.postgres.url`, so one `config.yaml` works both ways: run natively it
writes wherever the config points, and in the `audit` container compose sets
`DATABASE_URL` to the stack's own Postgres.

Rows older than `export.postgres.retention_days` (default 30) are deleted once an
hour by the writer; set it to `0` to keep everything. Each day of nonstop capture
with four providers is roughly 65 MB, so the default caps the database at about
2 GB (about twice that with gRPC filter audits).

Grafana (http://127.0.0.1:3000) opens on `Feed comparison`: every source raced by transaction.
It stays empty with `local_deshred: false` and no gRPC feed. The detailed dashboard is `shred-audit`,
in the `shred-audit` folder: providers and the race on top, and three collapsed
**Filter audit** rows at the bottom (correctness per filter, violations, windows,
getBlock health, latency per window and bundle). The alert rules are in
`grafana/provisioning/alerting/filter-audit.yml`:

| alert | severity | fires when |
|---|---|---|
| Filter false positive | page | any `extra_in_block` in 15 m |
| Filter tag errors | page | any tag false positive / missing tag in 15 m |
| No ground truth | page | no successful `getBlock` in 10 m |
| Rotation stalled | page | no window from a source in 5 m (or none at all) |
| Missed rate | warn | > 0.5 % of a filter's matches missed over 30 m |
| Not in confirmed block | warn | > 2 % of a source's deliveries over 30 m |
| Windows failing | warn | > 3 windows ended in an error in 15 m |
| Vote flag / tagging protocol | warn | server `is_vote` or `filters` lists disagree |
| Slower than shreds | warn | p50 vs fastest shred provider > 50 ms (placeholder) |

#### Raw per-shred data: ClickHouse

ClickHouse is optional: `docker compose --profile raw up -d` (or `make up`) starts it on
`127.0.0.1:28123` (user `audit`, password `audit`, database `shred_audit`). With
`export.clickhouse.enabled: true` the collector writes, next to the Postgres aggregates:

| table | one row per | default retention |
|---|---|---|
| `fec_sets` | provider × FEC set: leader, `first_ns`, `decode_ns`, `data_complete_ns`, `last_ns`, `num_data`/`num_coding`, counts | `sets_retention_days: 30` |
| `shreds` | provider × received shred: kernel `rx_ns`, position in the set, `num_data`/`num_coding`, data-complete / last-in-slot flags, sender `src_ip:src_port`, local `dst_ip:dst_port`, a 16-bit `payload_tag` (a different tag on the same shred key = a different payload, not a resend) | `shreds_retention_days: 3` |
| `data_sets` | provider × data set rebuilt by the local deshred: slot, `start_index`/`end_index`, txs, rx of the completing shred, decode finish, CPU time, whether Reed-Solomon ran | `sets_retention_days` |
| `txns` | transaction × source (as `transactions.parquet`, plus `data_set_start`); the signature is kept as `sig_prefix`, its first 8 bytes read as a little-endian UInt64, because a full signature costs ~64 bytes a row | `shreds_retention_days` |
| `pings` | ICMP round, run only when echo went unanswered: `reason` (`echo_unanswered` / `echo_off`), sent / received / min / avg / max | `sets_retention_days` |
| `echo` | UDP echo probe to a provider sender IP (port `echo_port`, or the provider's `echo`): RTT and clock offset | `sets_retention_days` |
| `clock` | sample of this host's clock-discipline state (`adjtimex`) | `sets_retention_days` |
| `counters` | counter × 15 s interval (deltas), including `ch_rows_lost` | `sets_retention_days` |

Retention is a ClickHouse TTL, re-applied from the config on every start (`0` keeps
everything). Measured on five providers (~3.25k shreds/s each): 3.8 bytes per shred row for the
timing columns, plus up to ~2 for `payload_tag` (the addresses repeat and compress to almost
nothing), and 14 bytes per set row. That is roughly 6–8 GB/day of shreds and 0.6 GB/day of sets.
Set `shreds: false` to keep only the sets. Tables created by older versions are upgraded in
place (new columns are added), but keep their old, larger `ts` column (`DateTime64(9)`, about
5 bytes per row more); drop and recreate them to get the smaller layout.

An insert that fails is retried three times. Anything still not written — or dropped because
the writer fell behind — is counted in `ch_batches_dropped`, `ch_batches_failed` and
`ch_rows_lost` (manifest and `counters` table): those are holes in ClickHouse, not shreds a
provider failed to send.

`fec_union(minutes=N)` is the FEC set as this host could have decoded it from **all** providers
combined (k-th distinct position across everyone), with the provider that delivered first:

```sql
SELECT quantile(0.5)((decode_ns - first_ns) / 1000) AS p50_fill_us
FROM shred_audit.fec_union(minutes = 10);
```

`shred_pairs(minutes=N)` is a parameterized view with the arrival difference of the
same shred between every two providers over the last N minutes:

```sql
SELECT a, b, count(), quantile(0.5)(b_minus_a_ns) / 1000 AS p50_us
FROM shred_audit.shred_pairs(minutes = 10)
WHERE a = 'terra-1'
GROUP BY a, b;
```

Grafana has a second dashboard, `shred-audit raw (ClickHouse)`, built on these tables.
The container is limited to 4 CPUs and 8 GB so heavy ad-hoc queries cannot starve the
collector's verify threads on the same host.

No contact point is provisioned — add yours in Grafana (Alerting → Contact
points). The tables are documented in `src/filters/schema.sql`; all rows are
per-window or per-slot deltas, so `SUM` them over a range.

### Investigating latency with your shreds-hub operator

To have your numbers matched against the hub's own records:

1. Nothing to configure for echo: every `ping_secs` the tool sends up to `echo_probes` small UDP
   probes to port `echo_port` (20010, shreds-hub's echo responder) on each provider sender IP.
   The hub replies with its own receive and send timestamps, so each probe gives the network RTT
   with the hub's turnaround taken out, plus the **clock offset between the hub and this host**.
   That offset is what makes the hub's send times and your receive times comparable. If the
   responder lives elsewhere, set `echo: "<ip>:<port>"` on the provider. A sender that leaves
   three probes in a row unanswered is pinged over ICMP for that round instead, and the
   manifest says so: `provider_pings[].method` is `echo`, `icmp` or `none` per IP, and a note
   lists every shred provider left without a clock offset. Open UDP 20010 outbound.
2. Keep the clock disciplined (chrony, or ptp4l + phc2sys). The tool samples the kernel's
   discipline state every `clock_secs` and warns in the manifest notes if the clock is
   unsynced or its estimated error is above 1 ms.
3. Run with `--dump-shreds` (zip) or ClickHouse export. Add the hub's deshred endpoint as a
   `type: deshred` provider to record its transactions too.

Shreds are matched on `(slot, fec_set_index, is_code, shred_index)`. Data sets are matched on
`(slot, start_index)`, which is the `completed_data_set_starting_shred_index` of the hub's
deshred messages; transactions are matched on the signature.

## The report

Each run writes **one** file, `shred-audit-<timestamp>.zip`. While it runs, every
`rotate_secs` window is sealed as a part under `out/.parts-<id>/`, which bounds memory and keeps
finished windows safe on disk. At exit the parts are copied into the one file as `part-000/`,
`part-001/`, … with a `run.json` at the top listing them. If the run is killed before that,
the next start bundles the parts it left behind. Read a table across the whole run with a glob,
for example `SELECT * FROM 'part-*/fec_sets.parquet'` in DuckDB after unzipping.

Each `part-NNN/` contains:

- **`manifest.json`** — details about the run, plus a **`notes`** section listing
  any data-quality caveats. **Always read the notes** — they tell you if a
  capture was incomplete before you draw conclusions from it. Its
  **`provider_shreds`** section breaks the raw shreds down per provider: parsed,
  malformed, wrong version, unsupported variant, no merkle root, no leader, bad
  signature, stripped proof, the `invalid_sig` / `invalid_data` /
  `invalid_unknown` split, delivery (`fec_sets`, `fec_sets_decodable`, `shreds_missed`,
  `shreds_duplicated`, `missed_pct`, which includes this host's own drops), and — with a gRPC feed configured — the
  `deshred_*` reconstruction counters. The same delivery table is printed at exit, together
  with the top senders whose traffic matched no provider: usually a provider IP missing from its
  `ips`. Those senders are not in the archive.
- **`fec_sets.parquet`** — one row per (provider, slot, FEC set) with timing,
  delivery counts, and validity. This is the table you compare providers on.
- **`shreds.parquet`** — one row per shred, only present if you passed
  `--dump-shreds`. `payload_tag` is the top 16 bits of the payload's FNV-1a hash, the same
  tag the hub stores, so a different tag on the same shred key is a different payload.
  `data_hash` is filled only for shreds that did not verify, which is when it is needed to
  tell a broken proof from altered content.
- **`transactions.parquet`** — one row per (transaction, source), only present if
  you passed `--dump-txns`. See below.
- **`data_sets.parquet`** — one row per (provider, data set) the local deshred rebuilt:
  `complete_rx_ns` (arrival of the shred that completed it), `decoded_ns`, `decode_cpu_ns`,
  `recovered`. Absent with `local_deshred: false` and no gRPC feed.
- **`probes.jsonl`** — one JSON object per line, told apart by `kind`: `echo` (UDP echo probe
  with hub timestamps, `rtt_ns`, `offset_ns`; a lost probe has them null), `ping` (ICMP round,
  with loss, only for an IP whose echo went unanswered; `reason` says why), `clock` (kernel
  clock-discipline sample). The per-IP outcome of the latest round is in the manifest's
  `provider_pings`: `method` (`echo` / `icmp` / `none`), `echo_target`, `rtt_ms`, `offset_ns`.

Load the Parquet files into whatever you like — DuckDB, pandas, Polars, a
spreadsheet importer — and compare. The columns that matter most:

| column | meaning |
|---|---|
| `provider`, `slot`, `fec_set_index` | which provider, which set |
| `decode_ns` | when the set became usable (lower = faster; this is the race) |
| `first_ns`, `last_ns` | when this provider's first / last good shred arrived |
| `is_valid` | the set fully decoded and every shred checked out |
| `invalid_sig` | sent the leader's real data behind a broken proof |
| `invalid_data` | sent data the leader never signed (**a red flag**) |
| `missed` | shreds the set expected but this provider didn't deliver |
| `data_complete_ns` | when every data shred had arrived: usable with no Reed-Solomon recovery |
| `num_data`, `num_coding` | the set's shape, as the shreds declared it |

Timing only ever counts *good* shreds — a provider can't look fast by spraying
garbage early, because invalid or duplicate shreds never move its timestamps.

### What "invalid" really means

The tool is careful to separate honest mistakes from tampering, because these
reports are evidence you might hand back to a provider:

- **broken proof** (`invalid_sig`) — the block data is provably the leader's; only
  the signature proof is malformed. Unusable, but nothing was altered.
- **altered data** (`invalid_data`) — the data differs from the copy the leader
  actually signed. This is the serious one.
- **can't tell** (`invalid_unknown`) — no provider gave a leader-signed copy of
  that exact shred to compare against, so it's never lumped in with the above.

Separately, every shred that fails the signature check is counted either as
`sig_bad` or, when its chained merkle root and proof are all zeros, as
`proof_stripped`. A stripped shred carries the leader's genuine data with the
authentication removed — typically a relay that rebuilt the shred with its own
erasure recovery and forwarded it without the proof. A validator rejects it just
the same, so it still counts as invalid, but it is not a forgery.

Genuine Solana network pings that ride the same socket are recognised and
excluded — they are never counted against a provider.

### `transactions.parquet` — every arrival, not just the summary

The manifest's `txn_compare` block says *who won, on average*. This table is the
raw material behind it: one row per **(transaction, source)** — when that source
first had that transaction on this machine, and whatever the source itself said
about it.

Pass `--dump-txns` to write it. It needs the transaction comparison (on
unless you set `local_deshred: false` and have no gRPC feed), and it is as large as `--dump-shreds`:
every source repeats every transaction the cluster produces, votes included.

| column | meaning |
|---|---|
| `signature` | base58 `signatures[0]` — the join key across sources |
| `slot` | the slot this source attributed it to |
| `source` | source name from your config |
| `source_mode` | `shreds`, `grpc`, or `grpc-deshred` — the same vocabulary as the manifest |
| `first_rx_unix_ns` | when it first arrived **here**; this is the number the race is decided on |
| `server_created_at_ns` | when the sending server says it produced the message |
| `duplicate_count` | times this source sent it *again* after the first (0 = clean) |
| `is_vote` | a consensus vote rather than user traffic |
| `message_size` | size of the transaction in that source's own encoding |
| `connection_id` | which connection of that source delivered it, counting from 0 |

A null in the last four columns means **this kind of feed does not carry that
value** — never zero, and never "we lost it":

| | `server_created_at_ns` | `is_vote` | `message_size` | `connection_id` |
|---|---|---|---|---|
| `shreds` | — | yes | — | — |
| `grpc` | yes | yes | yes | yes |
| `grpc-deshred` | yes | yes | yes | yes |

The shred path has no server to timestamp anything, no connection to number, and
its transactions were rebuilt locally rather than received as messages.

Four things to know before you read it:

- **`server_created_at_ns` is another machine's clock.** Everything else in this
  tool is one host's `CLOCK_REALTIME`, which is why provider deltas are exact
  subtractions. Subtract this column from `first_rx_unix_ns` and you get network
  delay *plus that server's clock offset*, which nothing here measures. It is the
  source's claim about when it had the transaction, not a measured latency.
- **`is_vote` means the same thing on every row.** The gRPC feeds report it; the
  shred path derives it, using agave's simple-vote shape (one
  instruction into the vote program, fewer than three signatures). Votes are
  roughly half of mainnet traffic (~53 %), so `WHERE is_vote = false` is usually
  the first thing you write.
- **`message_size` is per-encoding.** Protobuf on the gRPC feeds. Compare it
  over time within one source, not between two.
- **A row appears when its race settles**, ~64 slots (≈25 s) behind the tip. The
  tail of a capture window therefore lands in the *next* archive, and a source
  re-delivering a transaction after that starts a fresh row at
  `duplicate_count = 0`.

```sql
-- median gap between what a feed claims and when it actually landed, votes out
SELECT source, source_mode,
       median(first_rx_unix_ns - server_created_at_ns) / 1000 AS us_behind_claim
FROM 'transactions.parquet'
WHERE is_vote = false AND server_created_at_ns IS NOT NULL
GROUP BY 1, 2;
```

---

Requires Linux (it uses kernel packet timestamping). Built on the agave Solana
crates.
