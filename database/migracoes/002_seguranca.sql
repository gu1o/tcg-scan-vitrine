-- Versão 2, Fase 6 (segurança): dados pessoais cifrados, chave de acesso só em hash, aceite dos termos, login com código + PKCE.
-- Idempotente (roda a cada boot). Converter os dados antigos precisa da CHAVE_CRIPTOGRAFIA, então fica no server.js
-- (migrarDadosCifrados): cifra `email` e `chave_acesso` em texto claro e apaga essas colunas.
ALTER TABLE streamers
    ADD COLUMN IF NOT EXISTS email_cifrado     TEXT,               -- AES-256-GCM "v1:iv:tag:dados"
    ADD COLUMN IF NOT EXISTS email_indice      CHAR(64) UNIQUE,    -- HMAC-SHA256 do e-mail normalizado: busca e unicidade
    ADD COLUMN IF NOT EXISTS chave_hash        CHAR(64) UNIQUE,    -- sha256 da chave de acesso: o join-room compara isto
    ADD COLUMN IF NOT EXISTS chave_cifrada     TEXT,               -- cópia cifrada só para montar os links da conta
    ADD COLUMN IF NOT EXISTS termos_versao     VARCHAR(20),        -- versão da política de privacidade aceita
    ADD COLUMN IF NOT EXISTS termos_aceitos_em TIMESTAMP;

CREATE TABLE IF NOT EXISTS codigos_login (   -- código de uso único (60 s) trocado pela sessão em /auth/token
    codigo_hash  CHAR(64) PRIMARY KEY,       -- sha256 do código; o código em si nunca vai ao banco
    streamer_id  VARCHAR(50) NOT NULL REFERENCES streamers(id) ON DELETE CASCADE,
    desafio_pkce CHAR(43) NOT NULL,          -- base64url(sha256(verificador)), RFC 7636 S256
    expira_em    TIMESTAMP NOT NULL,
    usado_em     TIMESTAMP
);
