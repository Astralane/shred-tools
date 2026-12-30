# shred-audit

See which of your shred feeds is faster. Run it on your own server and watch the result
live in your browser.

You need a Linux server with Docker, and two feeds to compare.

## 1. Download

```sh
git clone https://github.com/Astralane/shred-tools.git
cd shred-tools/shreds-audit
```

## 2. Add your feeds

Create a file called `config.yaml`, paste this, and fill in your keys:

```yaml
grpc_sources:
  - name: astralane
    url: http://fr1.shreds.astralane.io:12000
    x_token: YOUR_ASTRALANE_KEY
    mode: deshred

  - name: my-other-feed
    url: https://your-other-provider.com
    x_token: YOUR_OTHER_KEY
    mode: deshred
```

- `fr1` is Frankfurt. Pick the [region](../deshred-example/README.md#endpoints) closest to your server.
- If your other feed is a normal Geyser stream, write `mode: transactions` for it. It will be
  slower by design, because it sends transactions only after they are executed.
- If you receive raw shreds over UDP, see [below](#raw-shreds-udp).

## 3. Start

```sh
docker compose up -d
```

The first start takes about 10 minutes. After that it takes seconds.

## 4. See the result

On your own computer, run this and leave it open:

```sh
ssh -L 3000:localhost:3000 user@your-server
```

Now open **<http://localhost:3000>**. You'll see one line per feed:

- **Arrived first**: how often this feed was the fastest. Higher is better.
- **Delay**: how far behind the fastest feed it was. 0 means it was first.
- **Missed**: transactions that landed on chain but this feed never sent.

Let it run for an hour, then send us a screenshot.

To stop it, run `docker compose down`.

## Something is wrong?

- **A feed shows 0 transactions:** check its address and key, then run `docker compose restart audit`.
- **Missed stays empty:** the public Solana RPC is limiting you. Add `rpc_url: https://your-rpc.com`
  as the first line of `config.yaml` and restart.
- **"Port is already allocated":** start it with `GRAFANA_PORT=3001 POSTGRES_PORT=25432 docker compose up -d`,
  and use 3001 instead of 3000 in step 4.
- **Anything else:** send us the output of `docker compose logs audit`.

## Raw shreds (UDP)

Use this in `config.yaml` instead, with a separate port for each provider. You can also keep
both blocks and compare raw and decoded feeds with each other.

```yaml
providers:
  - name: astralane
    port: 20001
  - name: my-other-provider
    port: 20002
```

Open those UDP ports in your firewall, and run this once so your server doesn't drop packets:

```sh
sudo sysctl -w net.core.rmem_max=67108864
```

---

All settings and details are in [REFERENCE.md](REFERENCE.md).
