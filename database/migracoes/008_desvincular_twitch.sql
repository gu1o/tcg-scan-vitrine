-- Fase 7 (30/11/2026): e-mail da Twitch, desconectar a Twitch e aviso de política nova por e-mail.
-- Idempotente: o server.js roda todas as migrações a cada boot.

-- E-mail que o provedor informou (scope user:read:email), cifrado como streamers.email_cifrado. Atualizado a cada
-- login. Não é o e-mail da conta: só é oferecido no modal de desconectar a Twitch de uma conta sem senha.
ALTER TABLE contas_externas ADD COLUMN IF NOT EXISTS email_cifrado TEXT;

-- Desconectar a Twitch de uma conta sem senha com um e-mail novo: senha e e-mail ficam aqui até o código de
-- 6 dígitos (enviado para o e-mail novo) ser confirmado. Um pedido por conta; um pedido novo substitui o anterior.
CREATE TABLE IF NOT EXISTS desvinculos_pendentes (
    streamer_id   UUID PRIMARY KEY REFERENCES streamers(id) ON DELETE CASCADE,
    provedor      VARCHAR(20) NOT NULL,
    email_cifrado TEXT NOT NULL,
    email_indice  CHAR(64) NOT NULL,
    senha_hash    TEXT NOT NULL,
    codigo_hash   CHAR(64) NOT NULL,      -- sha256(streamer_id:codigo)
    tentativas    INT NOT NULL DEFAULT 0,
    expira_em     TIMESTAMP NOT NULL
);

-- Última versão da política avisada por e-mail (avisarPoliticaNova no server.js): evita repetir o e-mail a cada boot
ALTER TABLE streamers ADD COLUMN IF NOT EXISTS termos_avisado_versao VARCHAR(20);
