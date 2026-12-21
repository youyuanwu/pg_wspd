-- Skip pgbench's short-lived setup connection. The worker connections
-- persist from the first prepared INSERT until measurement finishes.
SET statement_timeout = '10s';
DO $$
BEGIN
    LOOP
        PERFORM pg_stat_clear_snapshot();
        EXIT WHEN EXISTS (SELECT FROM pg_stat_activity
                          WHERE application_name = 'pgbench' AND query LIKE 'INSERT INTO inserts%');
        PERFORM pg_sleep(0.001);
    END LOOP;
END $$;

SELECT (extract(epoch FROM statement_timestamp()) * 1000000)::bigint, pid, wait_event_type, wait_event
FROM pg_stat_activity
WHERE application_name = 'pgbench'
\watch interval=0.002 min_rows=1
