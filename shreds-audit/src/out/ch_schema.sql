CREATE TABLE IF NOT EXISTS {db}.fec_sets (
    host              LowCardinality(String),
    client_id         LowCardinality(String) DEFAULT '',
    provider          LowCardinality(String),
    slot              UInt64 CODEC(Delta, ZSTD(1)),
    fec_set_index     UInt32,
    leader            LowCardinality(String),
    first_ns          Int64 CODEC(Delta, ZSTD(1)),
    decode_ns         Nullable(Int64) CODEC(Delta, ZSTD(1)),
    data_complete_ns  Nullable(Int64) CODEC(Delta, ZSTD(1)),
    last_ns           Int64 CODEC(Delta, ZSTD(1)),
    num_data          Nullable(UInt16),
    num_coding        Nullable(UInt16),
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
    ts                DateTime MATERIALIZED toDateTime(intDiv(first_ns, 1000000000))
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (slot, fec_set_index, provider);

ALTER TABLE {db}.fec_sets
    ADD COLUMN IF NOT EXISTS client_id LowCardinality(String) DEFAULT '' AFTER host,
    ADD COLUMN IF NOT EXISTS data_complete_ns Nullable(Int64) CODEC(Delta, ZSTD(1)) AFTER decode_ns,
    ADD COLUMN IF NOT EXISTS num_data Nullable(UInt16) AFTER last_ns,
    ADD COLUMN IF NOT EXISTS num_coding Nullable(UInt16) AFTER num_data;

CREATE TABLE IF NOT EXISTS {db}.shreds (
    host            LowCardinality(String),
    client_id       LowCardinality(String) DEFAULT '',
    provider        LowCardinality(String),
    slot            UInt64 CODEC(Delta, ZSTD(1)),
    fec_set_index   UInt32 CODEC(Delta, ZSTD(1)),
    shred_index     UInt32 CODEC(Delta, ZSTD(1)),
    is_code         Bool,
    position        UInt16,
    num_data        Nullable(UInt16),
    num_coding      Nullable(UInt16),
    data_complete   Bool,
    last_in_slot    Bool,
    rx_ns           Int64 CODEC(Delta, ZSTD(1)),
    src_ip          IPv4,
    src_port        UInt16,
    dst_ip          IPv4,
    dst_port        UInt16,
    payload_tag     UInt16,
    sig_ok          Nullable(Bool),
    merkle_ok       Bool,
    proof_stripped  Bool,
    ts              DateTime MATERIALIZED toDateTime(intDiv(rx_ns, 1000000000))
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (slot, fec_set_index, is_code, shred_index, provider);

ALTER TABLE {db}.shreds
    ADD COLUMN IF NOT EXISTS client_id LowCardinality(String) DEFAULT '' AFTER host,
    ADD COLUMN IF NOT EXISTS position UInt16 AFTER is_code,
    ADD COLUMN IF NOT EXISTS num_data Nullable(UInt16) AFTER position,
    ADD COLUMN IF NOT EXISTS num_coding Nullable(UInt16) AFTER num_data,
    ADD COLUMN IF NOT EXISTS data_complete Bool AFTER num_coding,
    ADD COLUMN IF NOT EXISTS last_in_slot Bool AFTER data_complete,
    ADD COLUMN IF NOT EXISTS src_ip IPv4 AFTER rx_ns,
    ADD COLUMN IF NOT EXISTS src_port UInt16 AFTER src_ip,
    ADD COLUMN IF NOT EXISTS dst_ip IPv4 AFTER src_port,
    ADD COLUMN IF NOT EXISTS dst_port UInt16 AFTER dst_ip,
    ADD COLUMN IF NOT EXISTS payload_tag UInt16 AFTER dst_port;

CREATE TABLE IF NOT EXISTS {db}.data_sets (
    host            LowCardinality(String),
    client_id       LowCardinality(String),
    provider        LowCardinality(String),
    slot            UInt64 CODEC(Delta, ZSTD(1)),
    start_index     UInt32,
    end_index       UInt32,
    n_txs           UInt32,
    n_votes         UInt32,
    complete_rx_ns  Int64 CODEC(Delta, ZSTD(1)),
    decoded_ns      Int64 CODEC(Delta, ZSTD(1)),
    decode_cpu_ns   Int64,
    recovered       Bool,
    ts              DateTime MATERIALIZED toDateTime(intDiv(complete_rx_ns, 1000000000))
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (slot, start_index, provider);

CREATE TABLE IF NOT EXISTS {db}.txns (
    host                  LowCardinality(String),
    client_id             LowCardinality(String),
    sig_prefix            UInt64,
    slot                  UInt64 CODEC(Delta, ZSTD(1)),
    source                LowCardinality(String),
    source_mode           LowCardinality(String),
    first_rx_ns           Int64 CODEC(Delta, ZSTD(1)),
    server_created_at_ns  Nullable(Int64) CODEC(Delta, ZSTD(1)),
    data_set_start        Nullable(UInt32),
    duplicate_count       UInt32,
    is_vote               Nullable(Bool),
    message_size          Nullable(UInt32),
    connection_id         Nullable(UInt32),
    ts                    DateTime MATERIALIZED toDateTime(intDiv(first_rx_ns, 1000000000))
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (slot, sig_prefix, source);

CREATE TABLE IF NOT EXISTS {db}.pings (
    host          LowCardinality(String),
    client_id     LowCardinality(String),
    reason        LowCardinality(String),
    providers     Array(LowCardinality(String)),
    ip            IPv4,
    sent          UInt32,
    received      UInt32,
    rtt_min_ms    Nullable(Float64),
    rtt_avg_ms    Nullable(Float64),
    rtt_max_ms    Nullable(Float64),
    ts            DateTime64(9)
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (ip, ts);

ALTER TABLE {db}.pings ADD COLUMN IF NOT EXISTS reason LowCardinality(String) AFTER client_id;

CREATE TABLE IF NOT EXISTS {db}.echo (
    host          LowCardinality(String),
    client_id     LowCardinality(String),
    provider      LowCardinality(String),
    target_ip     IPv4,
    target_port   UInt16,
    seq           UInt64,
    client_tx_ns  Int64,
    client_rx_ns  Nullable(Int64),
    hub_rx_ns     Nullable(Int64),
    hub_tx_ns     Nullable(Int64),
    rtt_ns        Nullable(Int64),
    offset_ns     Nullable(Int64),
    ts            DateTime MATERIALIZED toDateTime(intDiv(client_tx_ns, 1000000000))
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (provider, ts);

CREATE TABLE IF NOT EXISTS {db}.clock (
    host          LowCardinality(String),
    client_id     LowCardinality(String),
    synced        Bool,
    offset_ns     Int64,
    esterror_us   Int64,
    maxerror_us   Int64,
    status        Int32,
    ts            DateTime64(9)
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (host, ts);

CREATE TABLE IF NOT EXISTS {db}.counters (
    host          LowCardinality(String),
    client_id     LowCardinality(String),
    name          LowCardinality(String),
    value         Int64,
    ts            DateTime64(3)
) ENGINE = MergeTree
PARTITION BY toDate(ts)
ORDER BY (host, name, ts);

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
WHERE a.provider != b.provider;

CREATE OR REPLACE VIEW {db}.fec_union AS
SELECT
    slot,
    fec_set_index,
    toUInt32(greatest(max(nd), max(dc))) AS num_data,
    count() AS positions,
    min(rx) AS first_ns,
    if(num_data > 0 AND positions >= num_data, arraySort(groupArray(rx))[num_data], NULL) AS decode_ns,
    argMin(provider, rx) AS first_provider,
    fromUnixTimestamp64Nano(min(rx)) AS ts
FROM
(
    SELECT
        slot,
        fec_set_index,
        is_code,
        position,
        min(rx_ns) AS rx,
        argMin(provider, rx_ns) AS provider,
        max(ifNull(num_data, 0)) AS nd,
        max(if(data_complete, position + 1, 0)) AS dc
    FROM {db}.shreds
    WHERE ts >= now() - toIntervalMinute({minutes:UInt32})
      AND merkle_ok AND sig_ok = true
    GROUP BY slot, fec_set_index, is_code, position
)
GROUP BY slot, fec_set_index
