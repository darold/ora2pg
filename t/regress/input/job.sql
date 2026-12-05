BEGIN
  DBMS_JOB.SUBMIT(:jobno, 'hr.purge_log;', SYSDATE, 'SYSDATE + 1');
END;
/
