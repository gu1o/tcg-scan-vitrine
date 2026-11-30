-- 30/11/2026: horários no fuso do Brasil. O Postgres do Docker roda em UTC e as colunas eram TIMESTAMP (sem fuso):
-- CURRENT_TIMESTAMP gravava a hora UTC "solta" e quem lia (Node no fuso de São Paulo, cliente SQL) via +3 h.
-- Agora TIMESTAMPTZ (instante absoluto; os valores antigos são lidos como UTC) e o banco exibe em America/Sao_Paulo.
-- Idempotente: só converte o que ainda é TIMESTAMP.
DO $$
DECLARE c record;
BEGIN
  FOR c IN SELECT table_name, column_name FROM information_schema.columns
           WHERE table_schema = 'public' AND data_type = 'timestamp without time zone' LOOP
    EXECUTE format('ALTER TABLE %I ALTER COLUMN %I TYPE TIMESTAMPTZ USING %I AT TIME ZONE ''UTC''',
                   c.table_name, c.column_name, c.column_name);
  END LOOP;
  -- Vale para conexões novas (psql, DBeaver, pool do Node após reiniciar); tcg, tcg_dev ou tcg_teste
  EXECUTE format('ALTER DATABASE %I SET timezone = ''America/Sao_Paulo''', current_database());
END $$;
