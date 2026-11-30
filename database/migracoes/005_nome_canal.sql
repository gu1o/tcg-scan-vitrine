-- Troca do nome do canal pelo próprio usuário (contas com e-mail e senha), 1 vez a cada DIAS_TROCA_NOME (2026-11-17).
-- NULL = nunca trocou. Contas criadas pela Twitch não usam: o nome acompanha o display_name a cada login.
ALTER TABLE streamers ADD COLUMN IF NOT EXISTS nome_canal_alterado_em TIMESTAMP;
