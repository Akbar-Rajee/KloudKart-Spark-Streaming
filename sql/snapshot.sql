-- snapshot.sql — the numbers Nana cares about, in one row. Take one before and
-- one after any test or incident; they must match when no new events arrived.
--   Get-Content sql/snapshot.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
SET search_path = kloudkart, public;
SELECT date_trunc('second', now())                                            AS taken_at_utc,
       (SELECT count(*) FROM shopper_events)                          AS raw_events,
       (SELECT count(*) FROM shopper_events WHERE event_type='purchase') AS raw_purchases,
       (SELECT coalesce(sum(quantity*unit_price_ghs),0) FROM shopper_events WHERE event_type='purchase') AS raw_purchase_value,
       (SELECT coalesce(sum(views),0) FROM scoreboard_minute)         AS sb_views,
       (SELECT coalesce(sum(add_to_carts),0) FROM scoreboard_minute)  AS sb_carts,
       (SELECT coalesce(sum(purchases),0) FROM scoreboard_minute)     AS sb_purchases,
       (SELECT coalesce(sum(purchase_value_ghs),0) FROM scoreboard_minute) AS sb_purchase_value,
       (SELECT count(*) FROM quarantine_events)                       AS quarantined,
       (SELECT count(*) FROM file_manifest)                           AS files_read,
       (SELECT count(*) FROM batch_log)                               AS batches,
       (SELECT coalesce(sum(duplicates),0) FROM batch_log)            AS duplicates_rejected,
       (SELECT count(*) FROM v_scoreboard_mismatch)                   AS scoreboard_mismatches;
