-- Rodízio do preço médio (2026-11-17): cada noite o scraper busca o "Preço médio" da MYP de um lote de cartas,
-- as mais antigas primeiro. Esta coluna diz quando o médio da carta foi buscado (NULL = nunca).
ALTER TABLE precos_principal ADD COLUMN IF NOT EXISTS medio_atualizado_em TIMESTAMP;

-- Médios já buscados antes do rodízio (sv03.5, cel25c): médio acima do mínimo só vem da página da carta
UPDATE precos_principal SET medio_atualizado_em = ultima_atualizacao
WHERE medio_atualizado_em IS NULL AND preco_medio > preco_minimo;
