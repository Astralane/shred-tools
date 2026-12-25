# shred-tools

Tools and examples for Astralane shred, deshred and post-pack services.

## Measuring your shred providers

**[`shreds-audit/`](shreds-audit/)**: run it on your machine for 10 minutes and send
us the one zip file it produces. It shows how fast and how complete each of your shred
providers is. Start with its [README](shreds-audit/README.md); it is four short steps.

## Client examples

- **[`shreds-example/`](shreds-example/)**: receive raw shreds forwarded by shreds-hub.
- **[`deshred-example/`](deshred-example/)**: subscribe to the Decoded Shreds gRPC
  service with account filters and stream decoded transactions.
- **[`postpack-example/`](postpack-example/)**: subscribe to the post-pack relay with
  account, program, signer, validator and instruction filters and stream packed
  transactions.

## Internal

- **[`deshred/`](deshred/)**: library that rebuilds transactions from shreds, used by
  shreds-audit.
- **[`proto/`](proto/)**: protobuf definitions (Geyser, preconf) shared by the tools.
- **[`postpack-tools/`](postpack-tools/)**: local post-pack test tooling: mock Rakurai,
  BAM and Gravity providers, a preconf admin API mock, and a fake tip transaction
  generator.
