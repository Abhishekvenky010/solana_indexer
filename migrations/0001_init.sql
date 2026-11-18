-- 0001_init.sql -- the smallest schema that is still production-shaped.
--
-- Three tables, each one solving a problem we identified on day 0:
--   1. decoded data          (what we came for)
--   2. indexer_state         (the note on the wall -> resume after restart)
--   3. dlq                   (the spill tray -> nothing disappears silently)
--
-- Apply with: ./scripts/migrate.sh

-- ---------------------------------------------------------------------------
-- 1. Decoded domain data
-- ---------------------------------------------------------------------------
-- NOTE ON THE PRIMARY KEY:
--   (signature, ix_index) is the IDEMPOTENCY KEY.
--   A transaction can contain several instructions, so the signature alone is
--   not unique. With this key, `ON CONFLICT DO NOTHING` makes re-processing
--   safe -- which is what at-least-once delivery requires.
create table if not exists pump_fun_trades (
    signature      text             not null,
    ix_index       smallint         not null,
    slot           bigint           not null,
    block_time     timestamptz,
    mint           text             not null,
    trader         text             not null,
    is_buy         boolean          not null,
    sol_amount     numeric(20, 9)   not null,
    token_amount   numeric(20, 9)   not null,
    program_id     text             not null,
    inserted_at    timestamptz      not null default now(),

    primary key (signature, ix_index)
);

-- Queries are almost always "these trades, newest first, for this mint".
create index if not exists pump_fun_trades_mint_slot_idx
    on pump_fun_trades (mint, slot desc);

create index if not exists pump_fun_trades_slot_idx
    on pump_fun_trades (slot desc);

-- ---------------------------------------------------------------------------
-- 2. Checkpoint
-- ---------------------------------------------------------------------------
-- Single row (id = 1). Updated in the SAME transaction as the batch insert,
-- so data and checkpoint can never disagree after a crash.
create table if not exists indexer_state (
    id             smallint         primary key default 1 check (id = 1),
    last_slot      bigint           not null default 0,
    last_signature text,
    updated_at     timestamptz      not null default now()
);

insert into indexer_state (id, last_slot)
values (1, 0)
on conflict (id) do nothing;

-- ---------------------------------------------------------------------------
-- 3. Dead letter queue
-- ---------------------------------------------------------------------------
-- Anything we could not parse or store lands here with enough context to
-- replay it later. If this table is empty after 72h, the parsers are solid.
create table if not exists dlq (
    id         bigserial    primary key,
    slot       bigint,
    signature  text,
    reason     text         not null,
    payload    jsonb,
    created_at timestamptz  not null default now()
);

create index if not exists dlq_created_at_idx on dlq (created_at desc);
