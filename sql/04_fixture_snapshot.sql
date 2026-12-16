-- Export as raw, headerless TSV. Read cursors first so an early snapshot fails closed.
SELECT 'cursor', SOURCE_PARTITION_ID, SUCCESSFUL_CURSOR_OFFSET
FROM information_schema.PIPELINES_CURSORS
WHERE DATABASE_NAME = 'rtb_demo' AND PIPELINE_NAME = 'kafka_bid_request_results_v1'
ORDER BY SOURCE_PARTITION_ID;

SELECT LOWER(BIN_TO_UUID(event_id, 0)), schema_version, run_id, request_id,
       DATE_FORMAT(received_at, '%Y-%m-%dT%H:%i:%s.%fZ'), exchange_id, publisher_id,
       region, service_version, deadline_ms, duration_ms, outcome,
       DATE_FORMAT(ingested_at, '%Y-%m-%dT%H:%i:%s.%fZ')
FROM rtb_demo.bid_request_results
WHERE run_id = 'fixture-001'
ORDER BY event_id;
