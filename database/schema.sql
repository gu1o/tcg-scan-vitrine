-- 1. Tabelas de Catálogo e Preços
CREATE TABLE colecoes (
    id VARCHAR(50) PRIMARY KEY,
    nome VARCHAR(150) NOT NULL,
    total_cartas INT NOT NULL,
    data_lancamento DATE,
    criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE cartas (
    id VARCHAR(50) PRIMARY KEY,
    colecao_id VARCHAR(50) REFERENCES colecoes(id),
    numero VARCHAR(20) NOT NULL,
    nome VARCHAR(150) NOT NULL,
    raridade VARCHAR(50),
    url_imagem TEXT NOT NULL
);

CREATE INDEX idx_cartas_colecao_numero ON cartas (colecao_id, numero);

CREATE TABLE precos_principal (
    carta_id VARCHAR(50) PRIMARY KEY REFERENCES cartas(id),
    preco_minimo DECIMAL(10,2) NOT NULL,
    preco_medio DECIMAL(10,2) NOT NULL,
    preco_maximo DECIMAL(10,2) NOT NULL,
    ultima_atualizacao TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE precos_snapshot (
    carta_id VARCHAR(50) PRIMARY KEY REFERENCES cartas(id),
    preco_minimo DECIMAL(10,2) NOT NULL,
    preco_medio DECIMAL(10,2) NOT NULL,
    preco_maximo DECIMAL(10,2) NOT NULL,
    ultima_atualizacao TIMESTAMP NOT NULL
);

-- 2. Tabelas de Gestão de Usuários e Telemetria (MVP)
CREATE TABLE streamers (
    id VARCHAR(50) PRIMARY KEY,
    nome_canal VARCHAR(100) NOT NULL,
    chave_acesso VARCHAR(100) UNIQUE NOT NULL,
    ativo BOOLEAN DEFAULT TRUE,
    criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE sessoes_uso (
    id UUID PRIMARY KEY,
    streamer_id VARCHAR(50) REFERENCES streamers(id),
    colecao_inicial_id VARCHAR(50) REFERENCES colecoes(id),
    inicio_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    fim_em TIMESTAMP,
    tempo_acao_segundos INT DEFAULT 0,
    tempo_standby_segundos INT DEFAULT 0,
    total_frames_processados INT DEFAULT 0,
    total_cartas_detectadas INT DEFAULT 0,
    total_buscas_manuais INT DEFAULT 0,
    trocas_colecao INT DEFAULT 0
);

CREATE TABLE logs_calibragem (
    id BIGSERIAL PRIMARY KEY,
    sessao_id UUID REFERENCES sessoes_uso(id),
    streamer_id VARCHAR(50) REFERENCES streamers(id),
    carta_id VARCHAR(50) REFERENCES cartas(id),
    origem VARCHAR(20) NOT NULL, -- 'camera_auto' ou 'busca_manual'
    score_matches INT,
    latencia_ms INT,
    criado_em TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
