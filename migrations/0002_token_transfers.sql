-- 0002 -- decoded SPL token transfers.
--
-- Column notes that matter later:
--   * amount is numeric(30,0), NOT bigint. u64 goes up to ~1.8e19, which is
--     larger than bigint's max (9.2e18). A bigint column would fail on huge
--     supplies -- at 3am, on one token, months in.
--   * `source`/`destination` are token accounts (ATAs), not wallets. Two
--     different things: one wallet owns many token accounts.
--   * mint is nullable because legacy Transfer does not carry it.

create table if not exists token_transfers (
    signature   text          not null,
    ix_index    smallint      not null,
    slot        bigint        not null,
    program     text          not null,
    mint        text,
    source      text          not null,
    destination text          not null,
    authority   text          not null,
    amount      numeric(30,0) not null,
    decimals    smallint,
    inserted_at timestamptz   not null default now(),

    -- idempotency key: replays of the same batch land here and bounce off
    primary key (signature, ix_index)
);

create index if not exists token_transfers_mint_slot_idx
    on token_transfers (mint, slot desc);

create index if not exists token_transfers_authority_slot_idx
    on token_transfers (authority, slot desc);

create index if not exists token_transfers_slot_idx
    on token_transfers (slot desc);
