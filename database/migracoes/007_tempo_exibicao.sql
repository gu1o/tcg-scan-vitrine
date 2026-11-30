-- Tempo da carta no overlay, escolhido pelo streamer no painel (doc §8.2, 2026-11-18). 0 = sem limite:
-- a carta fica até a próxima ou até o streamer tirar pelo painel.
ALTER TABLE streamers ADD COLUMN IF NOT EXISTS tempo_exibicao_s SMALLINT NOT NULL DEFAULT 8
  CHECK (tempo_exibicao_s BETWEEN 0 AND 600);
