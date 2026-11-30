-- streamers.id passa de texto (nome escolhido/derivado do canal) para UUID (2026-11-17, escolha do usuário).
-- O id não aparece mais nos links: painel/overlay acham o streamer pelo hash do token, e a URL leva o nome do canal
-- só para leitura. Links antigos (?streamer=<id antigo>&token=...) continuam valendo, porque o token não muda.
-- Idempotente: sai na hora se o id já é uuid. Tudo num bloco: ou converte as 7 tabelas, ou nada muda.
DO $$
DECLARE
    t TEXT;
BEGIN
    IF (SELECT data_type FROM information_schema.columns
        WHERE table_name = 'streamers' AND column_name = 'id') = 'uuid' THEN
        RETURN;
    END IF;

    ALTER TABLE streamers ADD COLUMN id_novo UUID NOT NULL DEFAULT gen_random_uuid();

    -- Cada tabela que aponta para streamers ganha a coluna nova preenchida pelo id antigo; apagar a velha
    -- leva junto a FK, o UNIQUE de contas_externas e o índice de sessoes_login (recriados abaixo)
    FOREACH t IN ARRAY ARRAY['sessoes_uso', 'logs_calibragem', 'contas_externas', 'sessoes_login', 'tokens_email', 'codigos_login'] LOOP
        EXECUTE format('ALTER TABLE %I ADD COLUMN streamer_uuid UUID', t);
        EXECUTE format('UPDATE %I x SET streamer_uuid = s.id_novo FROM streamers s WHERE s.id = x.streamer_id', t);
        EXECUTE format('ALTER TABLE %I DROP COLUMN streamer_id', t);
        EXECUTE format('ALTER TABLE %I RENAME COLUMN streamer_uuid TO streamer_id', t);
    END LOOP;

    ALTER TABLE streamers DROP CONSTRAINT streamers_pkey;
    ALTER TABLE streamers DROP COLUMN id;
    ALTER TABLE streamers RENAME COLUMN id_novo TO id;
    ALTER TABLE streamers ADD PRIMARY KEY (id);   -- o DEFAULT gen_random_uuid() fica: INSERT sem id ganha um

    -- Mesmas regras de antes: telemetria sem cascade, dados de login com cascade
    ALTER TABLE sessoes_uso     ADD FOREIGN KEY (streamer_id) REFERENCES streamers(id);
    ALTER TABLE logs_calibragem ADD FOREIGN KEY (streamer_id) REFERENCES streamers(id);
    FOREACH t IN ARRAY ARRAY['contas_externas', 'sessoes_login', 'tokens_email', 'codigos_login'] LOOP
        EXECUTE format('ALTER TABLE %I ALTER COLUMN streamer_id SET NOT NULL', t);
        EXECUTE format('ALTER TABLE %I ADD FOREIGN KEY (streamer_id) REFERENCES streamers(id) ON DELETE CASCADE', t);
    END LOOP;
    ALTER TABLE contas_externas ADD UNIQUE (streamer_id, provedor);
    CREATE INDEX idx_sessoes_login_streamer ON sessoes_login (streamer_id);
END $$;
