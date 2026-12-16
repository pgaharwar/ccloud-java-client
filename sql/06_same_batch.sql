-- Separate drill on an isolated demo Pipeline. Keep fixture-001 untouched.
-- Save one new GET /api/v1/events/example. While ingestion is paused, POST
-- that body twice. Both acknowledgments must have the same topic, partition
-- and UUID, with different offsets. Resume ingestion without resetting offsets.
-- Replace all four values below with the two receipts before running this query.
-- A passing row requires both offsets in the same successful batch and exactly
-- one stored row. An empty result is inconclusive, e.g. the batch history expired.
WITH pair AS (
    SELECT '<fresh-uuid-v7>' AS event_uuid, -1 AS partition_id,
           -1 AS first_offset, -1 AS second_offset
)
SELECT b.BATCH_ID, b.BATCH_SOURCE_PARTITION_ID, b.BATCH_EARLIEST_OFFSET,
       b.BATCH_LATEST_OFFSET, COUNT(*) AS stored_rows
FROM information_schema.PIPELINES_BATCHES b
JOIN pair p ON b.BATCH_SOURCE_PARTITION_ID = p.partition_id
JOIN rtb_demo.bid_request_results r ON r.event_id = UUID_TO_BIN(p.event_uuid, 0)
WHERE b.DATABASE_NAME = 'rtb_demo'
  AND b.PIPELINE_NAME = 'kafka_bid_request_results_v1'
  AND b.BATCH_STATE = 'Succeeded' AND b.BATCH_PARTITION_STATE = 'Succeeded'
  AND p.first_offset >= 0 AND p.second_offset > p.first_offset
  AND b.BATCH_EARLIEST_OFFSET <= p.first_offset
  AND b.BATCH_LATEST_OFFSET > p.second_offset
GROUP BY b.BATCH_ID, b.BATCH_SOURCE_PARTITION_ID, b.BATCH_EARLIEST_OFFSET, b.BATCH_LATEST_OFFSET
HAVING COUNT(*) = 1;
