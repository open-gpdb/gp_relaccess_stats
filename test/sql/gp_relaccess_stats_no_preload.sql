-- Run against a server without gp_relaccess_stats in shared_preload_libraries:
-- make installcheck REGRESS=gp_relaccess_stats_no_preload
CREATE EXTENSION gp_relaccess_stats;
SET search_path TO relaccess;

-- Record the backend PID to verify each error preserves the same session.
SELECT pg_backend_pid() AS original_backend_pid \gset

-- These functions need shared memory and should report a configuration error.
SELECT relaccess_stats_update();
SELECT pg_backend_pid() = :original_backend_pid AS same_backend_after_update;
SELECT relaccess_stats_dump();
SELECT pg_backend_pid() = :original_backend_pid AS same_backend_after_dump;
SELECT relaccess_stats_fillfactor();
SELECT pg_backend_pid() = :original_backend_pid AS same_backend_after_fillfactor;

-- Reading dump files does not require shared memory.
SELECT count(*) FROM __get_db_stats_from_dump();

DROP EXTENSION gp_relaccess_stats;
