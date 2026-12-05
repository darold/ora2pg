-- Old style jobs
DECLARE
  v_job NUMBER;
BEGIN
  DBMS_JOB.SUBMIT(v_job, 'hr.purge_log(''APP'', 30);', SYSDATE, 'SYSDATE + 1');
  DBMS_JOB.SUBMIT(job => v_job, what => 'hr.refresh_stats;', next_date => TRUNC(SYSDATE) + 1, interval => 'TRUNC(SYSDATE) + 1 + 2/24');
  COMMIT;
END;
/

-- Scheduler jobs
BEGIN
  DBMS_SCHEDULER.CREATE_JOB (
    job_name        => 'HR.NIGHTLY_PURGE',
    job_type        => 'PLSQL_BLOCK',
    job_action      => 'BEGIN hr.purge_log(''ALL'', 90); END;',
    start_date      => SYSTIMESTAMP,
    repeat_interval => 'FREQ=DAILY; BYHOUR=2; BYMINUTE=0',
    end_date        => TO_TIMESTAMP('2030-12-31', 'YYYY-MM-DD'),
    enabled         => TRUE,
    comments        => 'Purge (old) logs; every night');
END;
/
