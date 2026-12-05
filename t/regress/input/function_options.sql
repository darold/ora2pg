CREATE OR REPLACE FUNCTION empty_check (p_s IN VARCHAR2) RETURN NUMBER IS
BEGIN
  IF p_s IS NULL THEN
    RETURN 0;
  END IF;
  IF p_s = '' THEN
    RETURN -1;
  END IF;
  RETURN LENGTH(p_s || NULL);
END empty_check;
/

CREATE OR REPLACE FUNCTION out_params (p_in IN NUMBER, p_out OUT NUMBER, p_io IN OUT VARCHAR2) RETURN NUMBER IS
BEGIN
  p_out := p_in * 2;
  p_io := p_io || 'x';
  RETURN p_in;
END out_params;
/
