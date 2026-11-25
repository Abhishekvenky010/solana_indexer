-- 0003 -- index for keyset pagination.
--
-- `/transfers` walks the table newest-first with a row comparison:
--
--     where (slot, signature, ix_index) < ($1, $2, $3)
--     order by slot desc, signature desc, ix_index desc
--
-- Postgres can use only ONE index for the ordering, and it must match the
-- ORDER BY *and* the comparison, column for column, direction for direction.
-- The day-2 index (slot desc) stops being enough the moment the cursor includes
-- a second column: the planner would fetch every row at that slot and sort.
--
-- Order of the key columns matters more than the number of indexes. Getting it
-- wrong is invisible: the query still returns the right rows, just slowly, and
-- only once the table is big enough for you to notice.
create index if not exists token_transfers_keyset_idx
    on token_transfers (slot desc, signature desc, ix_index desc);

-- `token_transfers_slot_idx` (slot desc) is now a prefix of the index above,
-- so it is redundant for any query that only filters/sorts on slot. It is left
-- in place deliberately: dropping an index is a performance change that
-- deserves its own `explain analyze` before and after, not a side effect of
-- adding a new one.
