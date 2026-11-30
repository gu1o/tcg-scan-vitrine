-- Versão 2, Fase 6 (doc §9.3): contas do Portal do Streamer.
-- Idempotente: o server.js roda todas as migrações em database/migracoes/ a cada boot.
-- O e-mail fica cifrado (002_seguranca.sql); a coluna em texto claro que existia aqui foi removida.
ALTER TABLE streamers
    ADD COLUMN IF NOT EXISTS email_verificado BOOLEAN DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS senha_hash       TEXT,                 -- scrypt do Node: "salt:hash" em hex
    ADD COLUMN IF NOT EXISTS avatar_url       TEXT,
    ADD COLUMN IF NOT EXISTS aprovado_em      TIMESTAMP;            -- nulo = aguardando aprovação
ALTER TABLE streamers ALTER COLUMN ativo SET DEFAULT FALSE;         -- autocadastro nasce sem acesso

-- Testers cadastrados pelo admin antes da V2 já estavam liberados. Contas com login (senha ou OAuth) nunca entram aqui.
UPDATE streamers s SET aprovado_em = s.criado_em
WHERE s.aprovado_em IS NULL AND s.senha_hash IS NULL AND s.ativo
  AND NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'contas_externas');

CREATE TABLE IF NOT EXISTS contas_externas (  -- logins OAuth vinculados à conta (twitch | kick | youtube)
    provedor     VARCHAR(20) NOT NULL,
    id_externo   VARCHAR(100) NOT NULL,       -- id estável do provedor (Twitch user id, Kick user_id, Google sub)
    streamer_id  VARCHAR(50) NOT NULL REFERENCES streamers(id) ON DELETE CASCADE,
    login        VARCHAR(100),                -- login/handle no provedor, só exibição
    vinculado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (provedor, id_externo),
    UNIQUE (streamer_id, provedor)
);

CREATE TABLE IF NOT EXISTS sessoes_login (    -- sessão do portal (cookie), revogável no logout/desativação
    token_hash  CHAR(64) PRIMARY KEY,         -- sha256 do token do cookie; o token em si nunca vai ao banco
    streamer_id VARCHAR(50) NOT NULL REFERENCES streamers(id) ON DELETE CASCADE,
    criado_em   TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    expira_em   TIMESTAMP NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sessoes_login_streamer ON sessoes_login (streamer_id);

CREATE TABLE IF NOT EXISTS tokens_email (     -- verificação de e-mail e redefinição de senha (Fase 8)
    token_hash  CHAR(64) PRIMARY KEY,
    streamer_id VARCHAR(50) NOT NULL REFERENCES streamers(id) ON DELETE CASCADE,
    tipo        VARCHAR(20) NOT NULL,         -- 'verificar_email' | 'redefinir_senha'
    expira_em   TIMESTAMP NOT NULL,
    usado_em    TIMESTAMP
);
