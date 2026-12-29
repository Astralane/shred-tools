# shred-audit

Measures how fast and how complete each of your shred providers is, from your own
machine. You run it for 10 minutes, then send us **one zip file**.

You need: a Linux machine that your providers send shreds to, and about 20 minutes.
It can also measure decoded shreds: see [Decoded shreds](#decoded-shreds-grpc).

---

## 1. Install (once)

```sh
sudo apt install -y build-essential pkg-config git
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y
source "$HOME/.cargo/env"

git clone https://github.com/Astralane/shred-tools.git
cd shred-tools/shreds-audit
cargo build --release
```

The build takes 5–15 minutes. It is done when you see `Finished`. Warnings are fine;
only a line starting with `error:` is a problem.

Then raise the network buffer, so your machine doesn't drop packets:

```sh
sudo sysctl -w net.core.rmem_max=67108864
```

## 2. Configure

```sh
cp config.example.yaml config.yaml
```

Replace the whole content of `config.yaml` with this, and edit the marked lines:

```yaml
rpc_url: "https://api.mainnet-beta.solana.com"   # any mainnet RPC you have
client_id: "123"                                  # the id we gave you (NOT your API key)

providers:                                        # one entry per provider
  - name: astralane                               # any name you like
    port: 20001                                   # UDP port it sends shreds to
  - name: other-provider
    port: 20002
```

Each provider needs its own port. If two providers must share a port, add
`ips: ["<their sender ip>"]` to each, so they can be told apart.

**Firewall:** allow incoming UDP on those ports. Allow outgoing UDP to port 20010 and
outgoing ping (ICMP) to your providers; they're used to measure network latency.

### Decoded shreds (gRPC)

Skip this if you only use raw shreds. To measure our decoded stream, add this to the end of
`config.yaml`, with one entry per region you want to test:

```yaml
grpc_sources:
  - name: astralane-fra                           # any name, different for each entry
    url: "http://fr1.shreds.astralane.io:12000"
    x_token: "YOUR_SHREDS_API_KEY"                # your real API key goes here
    mode: deshred
    rotate: false                                 # without this you get only part of the stream
```

- The other regions are in the [endpoint list](../deshred-example/README.md#endpoints).
- **You also receive raw shreds on this machine:** keep `providers`. The tool compares both
  by when each transaction arrived.
- **You don't receive raw shreds:** delete the `providers` block. The decoded streams are then
  compared with each other, so add at least two.
- **You have a decoded stream from another provider:** add it as one more entry with the same
  `mode` and `rotate`. For a normal Geyser stream use `mode: transactions`; it sends
  transactions after execution, so expect it to be later.
- Run it on a server close to the region you test. The network distance is part of the result.

## 3. Run

```sh
./target/release/shred-audit --config config.yaml --duration-secs 600 --dump-shreds
```

A dashboard opens. In the first 30 seconds, check that **every provider shows packets**.
If one stays at zero, it isn't reaching you: stop with Ctrl-C and check that provider's
port and your firewall.

If you added `grpc_sources`, also pass `--dump-txns`, so the zip has the arrival time of
every transaction. The zip gets much larger:

```sh
./target/release/shred-audit --config config.yaml --duration-secs 600 --dump-shreds --dump-txns
```

The tool stops by itself after 10 minutes and prints a summary.

## 4. Send us

The file in `out/`:

```sh
ls out/shred-audit-*.zip
```

Send that **one `.zip`** to the Astralane team. Please also paste the summary printed at the end
of the run (the lines after `delivery per provider`).

The zip contains timings, counts, your hostname, provider names and IPs, and the RPC host.
It does **not** contain your config file, API keys or tokens.

---

## If something goes wrong

| What you see | What to do |
|---|---|
| A provider shows 0 packets | Wrong port, or the firewall blocks it. Check both and rerun. |
| `WARNING: this host dropped ... packets` | Your machine was overloaded. Run step 1's `sysctl` command, close other heavy programs, rerun. |
| `granted ... KiB (clamped by net.core.rmem_max)` | You skipped the `sysctl` command in step 1. |
| `config: no RPC endpoint` | Set `rpc_url` in `config.yaml`. |
| You stopped it early with Ctrl-C | That's fine: the zip is still written. Send it. |
| No dashboard, only text lines | Normal over some SSH sessions. Results are the same. |

Everything else is in [REFERENCE.md](REFERENCE.md), but you shouldn't need it.
