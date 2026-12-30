# postpack-example

A minimal Rust client for Astralane's **post-pack** relay. It streams transactions
that validators have packed into their blocks, as soon as the relay receives them
(`preconf.PreconfService/SubscribePreconfs`, defined in
[`proto/preconf.proto`](../proto/preconf.proto)).

This example:

1. connects to a relay and authenticates with your API key (`x-token` header),
2. sends one `SubscribePreconfsRequest` with your filters,
3. logs every transaction: slot, execution index, signature, leader, expected outcome
   and size in bytes,
4. reconnects if the stream drops.

Runs until Ctrl-C.

## Run

```sh
# Transactions that call Jupiter v6, except ones that touch a wallet you ignore
cargo run --release -- \
  --url <POSTPACK_URL> \
  --x-token <YOUR_API_KEY> \
  --program JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4 \
  --exclude-account <WALLET_PUBKEY>
```

Sample output:

```
INFO postpack_example] subscribed to <POSTPACK_URL>
INFO postpack_example] slot=377412345 index=184 sig=5xK...9Qm leader=9jx...V3t expected_to_fail=false bytes=612
INFO postpack_example] slot=377412346 index=unknown sig=3rT...c1P leader=Hz5...k8D expected_to_fail=unknown bytes=498
```

`--url` and `--x-token` can also be set with `POSTPACK_URL` / `POSTPACK_X_TOKEN`.
`RUST_LOG=debug` raises log verbosity.

## Filters

Flags map 1:1 onto `SubscribePreconfsRequest`. Flags that take a value are repeatable,
except `--predicate`. Pubkeys are base58 on the command line and raw 32 bytes in the
request.

| Flag                | Field                  | Meaning                                                                    |
| ------------------- | ---------------------- | -------------------------------------------------------------------------- |
| `--account`         | `accounts_of_interest` | Txs that **write** to any of these accounts.                               |
| `--program`         | `programs_of_interest` | Txs that reference any of these programs.                                  |
| `--require-account` | `accounts_required`    | Txs that reference **all** of these accounts, in any role.                 |
| `--exclude-account` | `excluded_accounts`    | Drop txs that reference any of these accounts, in any role.                |
| `--signer`          | `signers`              | Txs signed by any of these accounts.                                       |
| `--exclude-signer`  | `excluded_signers`     | Drop txs signed by any of these accounts.                                  |
| `--leader`          | `leaders`              | Txs from any of these validator identities.                                |
| `--leader-region`   | `leader_regions`       | Txs from validators in any of these regions.                               |
| `--predicate`       | `predicate`            | Txs that match a JSON predicate, see below.                                |
| `--include-votes`   | `include_votes`        | Also deliver simple vote txs, left out by default.                         |
| `--include-failed`  | `include_failed`       | Also deliver txs reported as failed, left out by default.                  |

A transaction is delivered when it matches **every** filter you set. Two pairs count as
one filter each: `--account` or `--program`, and `--leader` or `--leader-region`.

**With no filters you receive every transaction the relay has, and each one is charged.**

- Regions: `frankfurt`, `amsterdam`, `london`, `dublin`, `new_york`, `salt_lake_city`,
  `singapore`, `tokyo`. Validators without a known region match no region. A relay only
  filters the transactions it receives itself, so also connect to the relay nearest to
  the region.
- The `--include` flags only add candidates. The other filters still apply to them.
- Accounts loaded through a lookup table are matched when the relay has that table
  cached. Otherwise they never satisfy `--account`, `--program`, `--require-account` or
  a predicate that depends on them, and never exclude a transaction. Signers are always
  static keys, so signer filters are not affected.
- To change filters, open a new stream with the new request, then close the old one.

### Predicates

`--predicate` takes one JSON predicate for
[transaction-predicate-matcher](https://github.com/Astralane/transaction-predicate-matcher)
([schema](https://github.com/Astralane/transaction-predicate-matcher/blob/master/docs/schema_v1.md)).
It can test instruction data, accounts at a position, fees and more, combined with `and`,
`or` and `not`. It sees top-level instructions only, and `decoded_name` is not available.

### Examples

These commands read the endpoint and API key from the environment:

```sh
export POSTPACK_URL=<POSTPACK_URL>
export POSTPACK_X_TOKEN=<YOUR_API_KEY>
```

**Pump.fun sells of 1M to 10M tokens.** The three codes are `sell`, `sell_v2` and
`sell_v3`, and all three are in use. The amount follows the code, in units of a
millionth of a token. Programs add new versions of their instructions, so check which
codes are in use before you rely on a rule.

```sh
cargo run --release -- \
  --predicate '{"any_instruction":{"and":[
    {"program_id_is":"6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"},
    {"or":[
      {"discriminator":{"offset":0,"bytes":"33e685a4017f83ad"}},
      {"discriminator":{"offset":0,"bytes":"5df6823ce7e940b2"}},
      {"discriminator":{"offset":0,"bytes":"1c92de7726c469d5"}}
    ]},
    {"data_slice":{"offset":8,"kind":"u64_le","op":"ge","value":1000000000000}},
    {"data_slice":{"offset":8,"kind":"u64_le","op":"le","value":10000000000000}}
  ]}}'
```

**New Pump.fun tokens**, `create` and `create_v2`:

```sh
cargo run --release -- \
  --predicate '{"any_instruction":{"and":[
    {"program_id_is":"6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"},
    {"or":[
      {"discriminator":{"offset":0,"bytes":"181ec828051c0777"}},
      {"discriminator":{"offset":0,"bytes":"d6904cec5f8b31b4"}}
    ]}
  ]}}'
```

**A program and a high priority fee.** A predicate combines with the other filters. This
is Pump.fun transactions that pay at least 0.001 SOL in priority fees:

```sh
cargo run --release -- \
  --program 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P \
  --predicate '{"priority_fee_lamports":{"op":"ge","n":1000000}}'
```

**One token, including routed trades.** When a trade goes through a router, the Pump.fun
instruction runs inside the router's program and a predicate cannot see it. Match on the
accounts instead. This delivers buys as well as sells, of any size:

```sh
cargo run --release -- \
  --require-account 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P \
  --require-account <TOKEN_MINT>
```

**Validators in chosen regions:**

```sh
cargo run --release -- \
  --program 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P \
  --leader-region frankfurt \
  --leader-region amsterdam
```

**Order and outcome of the trades on one pool.** `--account` delivers every transaction
that writes to the bonding curve, and `--include-failed` adds the ones reported as failed,
which are charged like any other. Within a slot, a lower `index` runs first. Sort by it,
because transactions can arrive out of order:

```sh
cargo run --release -- \
  --account <BONDING_CURVE> \
  --include-failed
```

### Limits

Defaults for each API key. Contact us if you need higher pubkey, predicate cost or
connection limits.

- 50,000 pubkeys across all lists, 64 regions, and 4 MiB for the whole request.
- A predicate of 64 KiB with a cost of 256. Each node costs 1, except
  `account_contains`, `writable_account_contains`, `readonly_account_contains` and
  `ix_account_contains`, which cost 4, and `data_contains`, which costs 16.
- 5 open connections, and 120 new connections per minute, on each relay.

## Response

| `Preconf` field    | Meaning                                                                                                 |
| ------------------ | ------------------------------------------------------------------------------------------------------- |
| `slot`             | Slot the transaction was packed in.                                                                     |
| `data`             | Raw serialized `VersionedTransaction`.                                                                  |
| `leader`           | Validator identity, 32 bytes. Empty when unknown.                                                       |
| `execution_index`  | Leader's execution order within the slot. Unset when unknown.                                           |
| `expected_to_fail` | `true` or `false` when the validator's feed reports the outcome. **Unset means unknown, not success.**  |

- `execution_index` is not the position in the block, but transactions that write the
  same account keep their block order. Expect gaps, because filtered and failed
  transactions also have an index.
- Both optional fields depend on the validator's feed, so some transactions have them
  and others do not. Transactions with an unknown outcome are always delivered,
  with or without `--include-failed`.
- Where the first signature is in `data` depends on the transaction version. Legacy and
  v0: bytes `1..65`. v1 (first byte `0x81`): signatures are at the end, and the second
  byte is their count. See `first_signature` in [`src/main.rs`](src/main.rs).

## Errors

| Status               | Cause                                                                                              |
| -------------------- | -------------------------------------------------------------------------------------------------- |
| `UNAUTHENTICATED`    | no `x-token` header                                                                                |
| `PERMISSION_DENIED`  | the API key has no active post-pack access                                                         |
| `RESOURCE_EXHAUSTED` | out of credits, too many open connections, or too many new connections in a minute                 |
| `INVALID_ARGUMENT`   | a pubkey is not 32 bytes, a region is unknown, the predicate is invalid, or the filter is too large |
| `UNAVAILABLE`        | the relay is restarting, reconnect                                                                 |

Access can also end mid-stream, for example when credits run out. The stream then
closes with one of these statuses.

## Notes

- Each delivered transaction is charged in credits.
- The relay only sends `Preconf` messages and only serves `PreconfService`.
  `ValidatorSlotStart` and `PreconfAuthService` stay in the proto for compatibility
  with other preconf providers.
- Using another language? Generate a client from `proto/preconf.proto` with your
  gRPC toolchain. It is a single server-streaming call, so the flow matches this
  example.
