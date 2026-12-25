CREATE OR REPLACE FUNCTION hr.get_rate (p_id IN NUMBER, p_rate IN FLOAT) RETURN FLOAT IS
  v_rate  FLOAT(126);
  v_label VARCHAR2(20) := 'FLOAT(126)';
BEGIN
  SELECT CAST(p_rate AS FLOAT(126)) INTO v_rate FROM taxes WHERE id = p_id;
  RETURN v_rate;
END;
/
