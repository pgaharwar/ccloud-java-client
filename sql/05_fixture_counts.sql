-- Run after each drain. Expected totals are 100 rows, 100 distinct IDs, 10 timeouts and 10%.
SELECT COUNT(*) AS rows_seen, COUNT(DISTINCT event_id) AS unique_ids,
       SUM(CASE WHEN outcome = 'TIMEOUT' THEN 1 ELSE 0 END) AS timeouts,
       ROUND(100.0 * AVG(CASE WHEN outcome = 'TIMEOUT' THEN 1 ELSE 0 END), 2) AS timeout_pct
FROM rtb_demo.bid_request_results
WHERE run_id = 'fixture-001';

-- Each cohort has 25 requests. Exchange 101 / us-east-1 / 2.4.1 has seven timeouts.
SELECT exchange_id, region, service_version, COUNT(*) AS requests,
       SUM(CASE WHEN outcome = 'TIMEOUT' THEN 1 ELSE 0 END) AS timeouts,
       ROUND(100.0 * AVG(CASE WHEN outcome = 'TIMEOUT' THEN 1 ELSE 0 END), 2) AS timeout_pct
FROM rtb_demo.bid_request_results
WHERE run_id = 'fixture-001'
GROUP BY exchange_id, region, service_version
ORDER BY timeout_pct DESC, exchange_id, region, service_version;
