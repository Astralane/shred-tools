CREATE TABLE IF NOT EXISTS {db}.fec_sets (
    host              LowCardinality(String),
    provider          LowCardinality(String),
    slot              UInt64 CODEC(Delta, ZSTD(1)),
    fec_set_index     UInt32,
    leader            LowCardinality(String),
    first_ns          Int64 CODEC(Delta, ZSTD(1)),
    decode_ns         Nullable(Int64),
    last_ns           Int64 CODEC(Delta, ZSTD(1)),
    n_data            UInt32,
    n_code            UInt32,
    expected_total    Nullable(UInt32),
    missed            UInt32,
    invalid           UInt32,
    invalid_sig       UInt32,
    invalid_data      UInt32,
    invalid_unknown   UInt32,
    duplicated        UInt32,
    sig_unverifiable  UInt32,
    is_valid          Bool,
    last_in_slot      Bool,
    ts                DateTime64(9) MATERIALIZED fromUnixTimestamp64Nano(first_ns)
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (slot, fec_set_index, provider);

CREATE TABLE IF NOT EXISTS {db}.shreds (
    host            LowCardinality(String),
    provider        LowCardinality(String),
    slot            UInt64 CODEC(Delta, ZSTD(1)),
    fec_set_index   UInt32 CODEC(Delta, ZSTD(1)),
    shred_index     UInt32 CODEC(Delta, ZSTD(1)),
    is_code         Bool,
    rx_ns           Int64 CODEC(Delta, ZSTD(1)),
    sig_ok          Nullable(Bool),
    merkle_ok       Bool,
    proof_stripped  Bool,
    ts              DateTime64(9) MATERIALIZED fromUnixTimestamp64Nano(rx_ns)
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (slot, fec_set_index, is_code, shred_index, provider);

CREATE VIEW IF NOT EXISTS {db}.shred_pairs AS
SELECT
    slot,
    fec_set_index,
    is_code,
    shred_index,
    a.provider AS a,
    b.provider AS b,
    a.rx AS a_rx_ns,
    b.rx AS b_rx_ns,
    b.rx - a.rx AS b_minus_a_ns,
    fromUnixTimestamp64Nano(a.rx) AS ts
FROM
(
    SELECT slot, fec_set_index, is_code, shred_index, provider, min(rx_ns) AS rx
    FROM {db}.shreds
    WHERE ts >= now() - toIntervalMinute({minutes:UInt32})
    GROUP BY slot, fec_set_index, is_code, shred_index, provider
) AS a
INNER JOIN
(
    SELECT slot, fec_set_index, is_code, shred_index, provider, min(rx_ns) AS rx
    FROM {db}.shreds
    WHERE ts >= now() - toIntervalMinute({minutes:UInt32})
    GROUP BY slot, fec_set_index, is_code, shred_index, provider
) AS b
USING (slot, fec_set_index, is_code, shred_index)
WHERE a.provider != b.provider
