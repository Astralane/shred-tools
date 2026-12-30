# shred-audit

See which of your shred feeds is faster. Run it on your own server and watch the result
live in your browser.

You need a Linux server with Docker, and at least two feeds to compare.

## 1. Download

```sh
git clone https://github.com/Astralane/shred-tools.git
cd shred-tools/shreds-audit
```

## 2. Add your feeds

Create a file called `config.yaml` and list your feeds in it. Here is one of each type. Keep what
you have, delete the rest:

```yaml
providers:
  - name: astralane-shreds
    type: shred
    port: 20001

  - name: astralane-decoded
    type: deshred
    url: http://fr1.shreds.astralane.io:12000
    x_token: YOUR_ASTRALANE_KEY

  - name: my-geyser
    type: geyser
    url: https://your-geyser-provider.com:443
    x_token: YOUR_GEYSER_KEY
```

Names are up to you, but each one must be different.

### `shred`: raw shreds over UDP

- `port`: the port on your server that the shreds arrive on. Use a different one for each provider.
- Two programs can't listen on the same port. If your bot already uses it, stop the bot during the
  test, or ask your provider to send to a second port.

Open these ports in your firewall, and run this once so your server doesn't drop packets:

```sh
sudo sysctl -w net.core.rmem_max=67108864
```

If two providers send to the same port, add the IP each one sends from:

```yaml
providers:
  - name: astralane-shreds
    type: shred
    port: 20001
    ips: ["203.0.113.7"]

  - name: other-shreds
    type: shred
    port: 20001
    ips: ["203.0.113.8"]
```

### `deshred`: decoded shreds over gRPC

Transactions already rebuilt from shreds, sent before they are executed.

- `url`: `fr1` is Frankfurt. Use the [region](../deshred-example/README.md#endpoints) closest to
  your server.
- `x_token`: your Astralane API key.

Another provider works too if it supports `SubscribeDeshred`.

### `geyser`: Yellowstone gRPC

- `url`: the address your provider gave you.
- `x_token`: your token. Delete this line if you don't have one.

Geyser sends transactions after they are executed, so it is slower than shreds by design.

## 3. Start

```sh
docker compose up -d
```

The first start takes about 10 minutes. After that it takes seconds.

## 4. See the result

Open <http://localhost:3000> on the machine where it runs.

If that is a remote server, run this on your own computer first and leave it open. The page has
no password, so it is not open to the internet:

```sh
ssh -L 3000:localhost:3000 user@your-server
```

You'll see one line per feed:

- **Arrived first**: how often this feed was the fastest. Higher is better.
- **Delay**: how far behind the fastest feed it was. 0 means it was first.
- **Missed**: transactions that landed on chain but this feed never sent.

Let it run for an hour, then send us a screenshot.

To stop it, run `docker compose down`.

## 5. Send us the details (zip)

The screenshot shows who is faster. To find out why, we need the zip. This records 10 minutes:

```sh
docker compose stop audit
docker compose run --rm zip
docker compose start audit
```

Send us the newest `.zip` file from the `out/` folder.

- **Inside:** the arrival time of every shred and transaction, the names and
  IPs of your feeds, and the IP of your server. We use the IPs to see which way the shreds travel.
- **Not inside:** your keys, `config.yaml`, server name or RPC address.
- **Size:** can be a few hundred MB. If it is too big for the chat, send a download link.

## Something is wrong?

- **A feed shows 0 transactions:** check its address, key or port, then run `docker compose restart audit`.
- **Missed stays empty:** the public Solana RPC is limiting you. Add `rpc_url: https://your-rpc.com`
  as the first line of `config.yaml` and restart.
- **"Port is already allocated":** start it with `GRAFANA_PORT=3001 POSTGRES_PORT=25432 docker compose up -d`,
  and use 3001 instead of 3000 in step 4.
- **Anything else:** send us the output of `docker compose logs audit`.

---

All settings and details are in [REFERENCE.md](REFERENCE.md).
