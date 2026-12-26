CREATE OR REPLACE PACKAGE demo_pkg AS
  PROCEDURE process_rows;
  FUNCTION row_label (p_id IN NUMBER) RETURN VARCHAR2;
  PROCEDURE log_run (p_label IN VARCHAR2);
END demo_pkg;
/

CREATE OR REPLACE PACKAGE BODY demo_pkg AS

  g_count NUMBER := 0;

  FUNCTION plain_id (p_id IN NUMBER) RETURN NUMBER;

  PROCEDURE process_rows IS
    CURSOR c_rows IS
      SELECT id FROM demo_rows;

    -- Count the rows
    PROCEDURE count_row (p_id IN NUMBER) IS
    BEGIN
      IF p_id IS NOT NULL THEN
        g_count := g_count + 1;
      END IF;
    END count_row;

    PROCEDURE log_row (p_id IN NUMBER) IS
      v_label VARCHAR2(50);

      FUNCTION prefix (p_id IN NUMBER) RETURN VARCHAR2 IS
      BEGIN
        RETURN CASE WHEN p_id < 10 THEN '0' ELSE '' END;
      END;
    BEGIN
      v_label := prefix(p_id) || row_label(p_id);
      log_run(v_label);
    END;

  BEGIN
    FOR r IN c_rows LOOP
      count_row(r.id);
      log_row(r.id);
    END LOOP;
  END process_rows;

  FUNCTION row_label (p_id IN NUMBER) RETURN VARCHAR2 IS
  BEGIN
    RETURN 'row ' || TO_CHAR(plain_id(p_id));
  END row_label;

  FUNCTION plain_id (p_id IN NUMBER) RETURN NUMBER IS
  BEGIN
    RETURN ABS(p_id);
  END plain_id;

  PROCEDURE log_run (p_label IN VARCHAR2) IS
  BEGIN
    INSERT INTO demo_log (label, code) VALUES (p_label, 'BEGIN
  PROCEDURE start_run
END');
    g_count := 0;
  END log_run;

END demo_pkg;
/
