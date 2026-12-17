const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const readline = require('readline');
const { spawn } = require('child_process');
// HTTPS (TLS_CERT/TLS_KEY): em dev, `npm run certificado` gera um autoassinado em backend/certs/
const TLS = process.env.TLS_CERT && process.env.TLS_KEY
  ? { cert: fs.readFileSync(process.env.TLS_CERT), key: fs.readFileSync(process.env.TLS_KEY) } : null;
// CONFIAR_PROXY: quem pode informar IP/protocolo do cliente via X-Forwarded-*. Atrás do Cloudflare Tunnel o cloudflared
// fala com o gateway pelo loopback → CONFIAR_PROXY=loopback (req.ip = IP real nos limites de tentativa, req.protocol = https).
// Sem proxy, deixar vazio: senão qualquer um forja o próprio IP e escapa do rate limit.
const fastify = require('fastify')({
  logger: false, ...(TLS && { https: TLS }), trustProxy: process.env.CONFIAR_PROXY || false,
});
const { Server } = require('socket.io');
const { Pool } = require('pg');
const contas = require('./contas');
const nodemailer = require('nodemailer');

// Sem a chave não dá para ler e-mails nem montar links: falha no boot em vez de gravar dado ilegível
let cofre;
try {
  cofre = contas.criarCofre(process.env.CHAVE_CRIPTOGRAFIA);
} catch (err) {
  console.error(`${err.message}\nColoque em backend/.env (CHAVE_CRIPTOGRAFIA=...) e guarde uma cópia: sem ela os dados cifrados se perdem.`);
  process.exit(1);
}

const PORTA = Number(process.env.PORT) || 3000;
// Endereço público do site. Links de e-mail e o retorno OAuth usam ISTO, nunca o Host da requisição:
// um Host forjado no "esqueci a senha" mandaria o link de redefinição (com o token) para o domínio do atacante
const URL_PUBLICA = (process.env.URL_PUBLICA || `${TLS ? 'https' : 'http'}://localhost:${PORTA}`).replace(/\/$/, '');
const PASTA_ENGINE = path.join(__dirname, '..', 'core-engine');
const PASTA_FRONTEND = path.join(__dirname, '..', 'frontend');
const PYTHON = process.env.PYTHON || path.join(PASTA_ENGINE, '.venv', 'bin', 'python');
const INTERVALO_REEXIBIR_MS = 8000; // mesma carta parada na mesa não reanima o overlay antes disso
const FLUSH_TELEMETRIA_MS = 60_000;
const STATUS_ADMIN_A_CADA_S = 2;
// Aviso "carta não reconhecida" (só no painel): uma carta ficou na área TEMPO_VALIDACAO_MS sem ser reconhecida.
// "Tem carta" = frame com MIN_PONTOS_CARTA pontos ORB (teto 500, nfeatures do ORB). Calibrado em produção em
// 15/12/2026: sem carta (mesa vazia, mão) 0-72, carta na tela do celular 460-478 (carta impressa ≈ 450-500 nos
// testes locais). Sem amostra em produção de carta física, sleeve e playmat estampado: se o aviso disparar à toa
// ou faltar, o log "rajada encerrada" mostra os pontos de cada rajada.
const MIN_PONTOS_CARTA = 250;
const TEMPO_VALIDACAO_MS = 3000;
const ESPERA_RESPOSTAS_MS = 500; // no standby, o Python ainda pode estar respondendo os últimos frames

const io = new Server(fastify.server, { cors: { origin: '*' } });
const URL_BANCO = process.env.DATABASE_URL || 'postgresql://tcg:tcg@localhost:5432/tcg';
const db = new Pool({ connectionString: URL_BANCO });

// Preços vêm SEMPRE da Shadow Table (precos_snapshot), nunca da precos_principal
// Preços (precos_snapshot) + nome da coleção de várias cartas numa consulta (a carta e suas reimpressões).
// Banco fora do ar: devolve as cartas sem preço em vez de não exibir nada.
async function detalharCartas(cartas) {
  const reais = (v) => (v == null ? null : Number(v)); // DECIMAL chega como string do pg
  let porId = new Map();
  try {
    const { rows } = await db.query(
      `SELECT c.id, co.nome AS colecao_nome, p.preco_minimo, p.preco_medio, p.preco_maximo
       FROM cartas c JOIN colecoes co ON co.id = c.colecao_id LEFT JOIN precos_snapshot p ON p.carta_id = c.id
       WHERE c.id = ANY($1)`, [cartas.map((c) => c.id)]);
    porId = new Map(rows.map((r) => [r.id, r]));
  } catch (err) {
    console.error('Falha ao ler precos_snapshot, exibindo sem preço:', err.message);
  }
  return cartas.map((c) => {
    const r = porId.get(c.id) || {};
    return { ...c, colecao_nome: r.colecao_nome ?? null,
      preco_minimo: reais(r.preco_minimo), preco_medio: reais(r.preco_medio), preco_maximo: reais(r.preco_maximo) };
  });
}

// Painel/overlay/busca manual: o streamer é achado só pelo hash do token (128 bits, UNIQUE). O `streamer` da URL é o
// nome do canal, só para leitura: não identifica nada, então renomear o canal não quebra os links.
async function streamerDoToken(chave) {
  if (typeof chave !== 'string' || !chave) return undefined;
  const { rows } = await db.query('SELECT id, nome_canal, tempo_exibicao_s FROM streamers WHERE chave_hash = $1 AND ativo', [contas.sha256(chave)]);
  return rows[0];
}
// Token errado repetido no mesmo IP: corta antes de consultar o banco (abuso do motor/força bruta)
const excedeuTokenErradoPorIp = contas.criarLimitador(20, 15 * 60_000);

// ---------------------------------------------------------------------------
// Telemetria em memória (doc §1, pilar 3): contadores no Map, flush no banco a cada 60 s
// ---------------------------------------------------------------------------
const sessoesAtivas = new Map(); // roomId -> sessão

function novaSessao(streamer) {
  const sessao = {
    sessaoId: crypto.randomUUID(),
    streamerId: streamer.id,
    nomeCanal: streamer.nome_canal,
    conexoes: { painel: 0, overlay: 0 }, // contador: o streamer pode abrir duas abas
    modoAtual: 'standby',
    // Desde que o painel saiu do standby: inicioSemMatch = 1º frame com carta sem match (null = nada pendente)
    rajada: { inicioSemMatch: null, avisou: false, maxPontos: 0, maxScore: 0, reconheceu: false },
    tempoAcaoSegundos: 0,
    tempoStandbySegundos: 0,
    totalFramesProcessados: 0,
    totalCartasDetectadas: 0,
    totalBuscasManuais: 0,
  };
  // A linha nasce já na criação: logs_calibragem referencia sessao_id
  sessao.criada = persistirSessao(sessao).catch((err) => console.error('Falha ao criar sessão:', err.message));
  return sessao;
}

function persistirSessao(s, encerrar = false) {
  return db.query(
    `INSERT INTO sessoes_uso (id, streamer_id, tempo_acao_segundos, tempo_standby_segundos,
        total_frames_processados, total_cartas_detectadas, total_buscas_manuais, fim_em)
     VALUES ($1, $2, $3, $4, $5, $6, $7, CASE WHEN $8 THEN CURRENT_TIMESTAMP END)
     ON CONFLICT (id) DO UPDATE SET
        tempo_acao_segundos = EXCLUDED.tempo_acao_segundos,
        tempo_standby_segundos = EXCLUDED.tempo_standby_segundos,
        total_frames_processados = EXCLUDED.total_frames_processados,
        total_cartas_detectadas = EXCLUDED.total_cartas_detectadas,
        total_buscas_manuais = EXCLUDED.total_buscas_manuais,
        fim_em = EXCLUDED.fim_em`,
    [s.sessaoId, s.streamerId, s.tempoAcaoSegundos, s.tempoStandbySegundos,
      s.totalFramesProcessados, s.totalCartasDetectadas, s.totalBuscasManuais, encerrar]);
}

async function encerrarSessao(roomId) {
  const sessao = sessoesAtivas.get(roomId);
  if (!sessao) return;
  sessoesAtivas.delete(roomId);
  exibicaoPorSala.delete(roomId);
  await sessao.criada;
  await persistirSessao(sessao, true).catch((err) => console.error('Falha no flush final:', err.message));
}

// Relógio de 1 s: conta Ação vs Standby (só com o painel aberto) e avisa o admin a cada 2 s
let ticks = 0;
setInterval(() => {
  for (const s of sessoesAtivas.values()) {
    if (!s.conexoes.painel) continue;
    if (s.modoAtual === 'acao') s.tempoAcaoSegundos++;
    else s.tempoStandbySegundos++;
  }
  if (++ticks % STATUS_ADMIN_A_CADA_S) return;
  io.to('admin-room').emit('admin-status-salas', {
    salas_ativas: [...sessoesAtivas.values()].map((s) => ({
      streamerId: s.streamerId,
      nomeCanal: s.nomeCanal,
      painelConectado: s.conexoes.painel > 0,
      obsOverlayConectado: s.conexoes.overlay > 0,
      modoAtual: s.modoAtual,
      tempoAcaoSegundos: s.tempoAcaoSegundos,
      tempoStandbySegundos: s.tempoStandbySegundos,
      cartasLidasSessao: s.totalCartasDetectadas,
      buscasManuaisSessao: s.totalBuscasManuais,
    })),
  });
}, 1000);

setInterval(() => {
  for (const s of sessoesAtivas.values()) {
    persistirSessao(s).catch((err) => console.error('Falha no flush de telemetria:', err.message));
  }
}, FLUSH_TELEMETRIA_MS);

// Desligou o servidor (Ctrl+C, deploy, Python caiu): grava o que está na RAM antes de sair
// Memoizado: Ctrl+C derruba o Python também, e o segundo desligar() não pode sair antes do flush do primeiro
let desligando;
function desligar(code = 0) {
  desligando ||= Promise.all([...sessoesAtivas.keys()].map(encerrarSessao)).then(() => {
    // Mata o motor na hora: sozinho ele só nota o stdin fechado depois de carregar o catálogo
    // (minutos quando monta o índice FAISS), e com `npm run dev` reiniciando a cada arquivo salvo os motores se acumulariam
    python.kill();
    process.exit(code);
  });
  return desligando;
}
process.on('SIGINT', () => desligar());
process.on('SIGTERM', () => desligar());

// ---------------------------------------------------------------------------
// Exibição de carta (câmera ou busca manual) + log de calibragem
// ---------------------------------------------------------------------------
// O que está no overlay de cada sala: a carta e suas reimpressões (mesma arte), qual delas o streamer escolheu
// e se o overlay mostra todas. roomId -> { cartas, escolhida, mostrarTodas, em }
const exibicaoPorSala = new Map();

function emitirExibicao(roomId) {
  const { cartas, escolhida, mostrarTodas } = exibicaoPorSala.get(roomId);
  io.to(roomId).emit('exibir-carta', {
    ...cartas.find((c) => c.id === escolhida),
    variacoes: cartas.length > 1 ? cartas : [], // inclui a escolhida, na ordem de votos
    mostrarTodas: mostrarTodas && cartas.length > 1,
  });
}

// `variacoes` = reimpressões vindas do motor. Câmera vendo de novo uma carta do grupo já exibido (passado o
// INTERVALO_REEXIBIR_MS) reenvia a escolha do streamer em vez de voltar para a variação mais votada.
async function exibirCarta(roomId, carta, origem, scoreMatches = null, latenciaMs = null, variacoes = []) {
  let exibicao = exibicaoPorSala.get(roomId);
  if (origem === 'camera_auto' && exibicao?.cartas.some((c) => c.id === carta.id)) {
    exibicao.em = Date.now();
    emitirExibicao(roomId);
  } else {
    // Gravado antes do await: os próximos frames já caem na trava de reexibição
    exibicao = { cartas: [carta, ...variacoes], escolhida: carta.id, mostrarTodas: false, em: Date.now() };
    exibicaoPorSala.set(roomId, exibicao);
    exibicao.cartas = await detalharCartas(exibicao.cartas);
    if (exibicaoPorSala.get(roomId) === exibicao) emitirExibicao(roomId); // outra carta chegou durante a consulta
  }
  carta = exibicao.cartas.find((c) => c.id === exibicao.escolhida);
  const extras = exibicao.cartas.length > 1 ? ` (+${exibicao.cartas.length - 1} reimpressões)` : '';
  console.log(`[${roomId}] ${origem} ${carta.id} ${carta.nome}${extras} score=${scoreMatches} ${latenciaMs}ms R$${carta.preco_medio}`);

  const sessao = sessoesAtivas.get(roomId);
  if (!sessao) return;
  await sessao.criada;
  db.query(
    `INSERT INTO logs_calibragem (sessao_id, streamer_id, carta_id, origem, score_matches, latencia_ms)
     VALUES ($1, $2, $3, $4, $5, $6)`,
    [sessao.sessaoId, sessao.streamerId, carta.id, origem, scoreMatches, latenciaMs == null ? null : Math.round(latenciaMs)],
  ).catch((err) => console.error('Falha ao gravar logs_calibragem:', err.message));
}

// ---------------------------------------------------------------------------
// Motor Python vivo em background, 1 JSON por linha em stdin/stdout
// ---------------------------------------------------------------------------
const python = spawn(PYTHON, [path.join(PASTA_ENGINE, 'reconhecedor.py')], { stdio: ['pipe', 'pipe', 'inherit'] });
python.on('exit', (code) => {
  if (desligando) return; // fomos nós que matamos (desligar)
  console.error(`Motor Python encerrou (code ${code}). Derrubando o gateway.`);
  desligar(1);
});

// O motor leva segundos carregando o catálogo (minutos quando monta o índice FAISS ou sem o cache de descritores); até lá os painéis mostram "carregando" e os frames são descartados
let motorPronto = false;

// readline junta linhas que chegam quebradas entre chunks do stdout
readline.createInterface({ input: python.stdout }).on('line', (linha) => {
  let resultado;
  try {
    resultado = JSON.parse(linha);
  } catch (err) {
    return console.error('JSON inválido do Python:', linha);
  }
  if (resultado.pronto) {
    motorPronto = true;
    console.log('Motor pronto: reconhecimento liberado');
    return io.emit('motor-status', { pronto: true });
  }
  if (resultado.erro) return console.error('Erro no motor:', resultado.erro);

  const { roomId, carta } = resultado;
  const rajada = sessoesAtivas.get(roomId)?.rajada;
  if (rajada) validarCarta(roomId, rajada, resultado);
  if (!resultado.encontrada) return;

  // Trava por grupo, não por id: entre reimpressões o 1º lugar alterna a cada frame e o overlay piscava entre elas
  const atual = exibicaoPorSala.get(roomId);
  if (atual?.cartas.some((c) => c.id === carta.id) && Date.now() - atual.em < INTERVALO_REEXIBIR_MS) return;

  const sessao = sessoesAtivas.get(roomId);
  if (sessao) sessao.totalCartasDetectadas++;
  exibirCarta(roomId, carta, 'camera_auto', resultado.scoreMatches, resultado.latenciaMs, resultado.variacoes);
});

// Cronômetro da carta apresentada: reconheceu → zera; carta saiu da área → zera;
// carta continua sem match por TEMPO_VALIDACAO_MS → avisa o painel uma vez (até a carta mudar)
function validarCarta(roomId, rajada, resultado) {
  const pontos = resultado.pontosFrame || 0;
  rajada.maxPontos = Math.max(rajada.maxPontos, pontos);
  rajada.maxScore = Math.max(rajada.maxScore, resultado.scoreMatches || 0);
  if (resultado.encontrada || pontos < MIN_PONTOS_CARTA) {
    if (resultado.encontrada) rajada.reconheceu = true;
    rajada.inicioSemMatch = null;
    rajada.avisou = false;
    return;
  }
  rajada.inicioSemMatch ??= Date.now();
  if (Date.now() - rajada.inicioSemMatch >= TEMPO_VALIDACAO_MS) avisarNaoReconhecida(roomId, rajada);
}

function avisarNaoReconhecida(roomId, rajada) {
  if (rajada.avisou || rajada.inicioSemMatch === null) return;
  rajada.avisou = true;
  // Sala separada só com os painéis: o overlay (OBS) não mostra erro na live
  io.to(`${roomId}:painel`).emit('carta-nao-reconhecida');
  console.log(`[${roomId}] carta não reconhecida (${((Date.now() - rajada.inicioSemMatch) / 1000).toFixed(1)}s na área)`);
}

// ---------------------------------------------------------------------------
// Socket.io
// ---------------------------------------------------------------------------
// IP do cliente do socket. Atrás do Cloudflare Tunnel (CONFIAR_PROXY) a conexão chega do loopback e o IP real vem no
// CF-Connecting-IP, que o Cloudflare sobrescreve (o cliente não forja). Sem proxy, o endereço da conexão.
function ipDoSocket(socket) {
  const endereco = socket.handshake.address;
  const loopback = endereco === '127.0.0.1' || endereco === '::1' || endereco === '::ffff:127.0.0.1';
  return (process.env.CONFIAR_PROXY && loopback && socket.handshake.headers['cf-connecting-ip']) || endereco;
}

function negarAcesso(socket, motivo) {
  socket.emit('acesso-negado', { motivo });
  socket.disconnect(true);
}

io.on('connection', (socket) => {
  // Todo evento recebe um objeto: o `= {}` dos handlers só cobre undefined, e um emit com null
  // (42["join-room",null]) quebrava o destructuring fora de try e derrubava o processo inteiro.
  socket.use((pacote, next) => {
    if (pacote[1] === null || typeof pacote[1] !== 'object') pacote[1] = {};
    next();
  });
  socket.on('join-room', async ({ clientType, chaveAcesso } = {}) => {
    if (socket.data.clientType) return; // um join por socket, senão a contagem de conexões duplica
    if (clientType === 'admin') {
      // Admin = sessão do portal com a flag admin; o cookie vem no handshake (mesma origem)
      const admin = await contaDaSessao(socket.handshake.headers.cookie).catch(() => null);
      if (!eAdmin(admin)) return negarAcesso(socket, 'Faça login com uma conta de administrador');
      socket.join('admin-room');
      socket.data = { clientType };
      return;
    }
    if (clientType !== 'painel' && clientType !== 'overlay') return negarAcesso(socket, 'clientType inválido');

    const ip = ipDoSocket(socket);
    if (excedeuTokenErradoPorIp.consultar(ip)) return negarAcesso(socket, 'Muitas tentativas com link inválido. Espere 15 minutos');
    let streamer;
    try {
      streamer = await streamerDoToken(chaveAcesso);
    } catch (err) {
      console.error('Falha ao validar streamer:', err.message);
    }
    if (!streamer) {
      excedeuTokenErradoPorIp(ip);
      return negarAcesso(socket, 'Link inválido ou acesso desativado');
    }

    const roomId = streamer.id; // sala = UUID do streamer, nunca o que veio do cliente
    socket.join(roomId);
    if (clientType === 'painel') {
      socket.join(`${roomId}:painel`);
      socket.emit('motor-status', { pronto: motorPronto });
    }
    socket.data = { roomId, clientType };
    socket.emit('config-overlay', { tempoExibicaoS: streamer.tempo_exibicao_s });
    if (!sessoesAtivas.has(roomId)) sessoesAtivas.set(roomId, novaSessao(streamer));
    sessoesAtivas.get(roomId).conexoes[clientType]++;
  });

  // Reimpressões (mesma arte em várias coleções): o painel troca qual vai para o overlay ou mostra todas.
  // Só valem sobre o grupo exibido agora na sala, nunca um id qualquer vindo do cliente.
  const exibicaoDoPainel = () => (socket.data.clientType === 'painel' ? exibicaoPorSala.get(socket.data.roomId) : undefined);
  socket.on('escolher-variacao', ({ cartaId } = {}) => {
    const exibicao = exibicaoDoPainel();
    if (!exibicao?.cartas.some((c) => c.id === cartaId)) return;
    exibicao.escolhida = cartaId;
    exibicao.mostrarTodas = false; // escolher uma carta com todas na tela volta a mostrar só ela
    emitirExibicao(socket.data.roomId);
  });
  socket.on('mostrar-todas', ({ ativo } = {}) => {
    const exibicao = exibicaoDoPainel();
    if (!exibicao || exibicao.cartas.length < 2) return;
    exibicao.mostrarTodas = ativo === true;
    emitirExibicao(socket.data.roomId);
  });

  // Tempo da carta no overlay (doc §8.2): salvo por streamer e repassado na hora ao OBS e às outras abas do painel
  socket.on('config-overlay', async ({ tempoExibicaoS } = {}) => {
    const { roomId, clientType } = socket.data;
    if (clientType !== 'painel' || !Number.isInteger(tempoExibicaoS) || tempoExibicaoS < 0 || tempoExibicaoS > 600) return;
    try {
      await db.query('UPDATE streamers SET tempo_exibicao_s = $1 WHERE id = $2', [tempoExibicaoS, roomId]);
      io.to(roomId).emit('config-overlay', { tempoExibicaoS });
    } catch (err) {
      console.error('Falha ao salvar tempo_exibicao_s:', err.message);
    }
  });

  // Tira a carta da tela (único jeito no modo sem limite, além da próxima carta)
  socket.on('ocultar-carta', () => {
    if (socket.data.clientType === 'painel') io.to(socket.data.roomId).emit('ocultar-carta');
  });

  socket.on('stream-frame', ({ imageBase64 } = {}) => {
    const { roomId, clientType } = socket.data;
    const sessao = sessoesAtivas.get(roomId);
    if (clientType !== 'painel' || !sessao || !imageBase64 || !motorPronto) return;

    sessao.modoAtual = 'acao';
    sessao.totalFramesProcessados++;

    // Python atrasado: descarta o frame em vez de enfileirar latência
    if (python.stdin.writableLength > 1_000_000) return;
    python.stdin.write(JSON.stringify({ roomId, imageBase64 }) + '\n');
  });

  socket.on('status-standby', ({ emStandby } = {}) => {
    const sessao = sessoesAtivas.get(socket.data.roomId);
    if (socket.data.clientType !== 'painel' || !sessao) return;
    sessao.modoAtual = emStandby ? 'standby' : 'acao';
    const { rajada } = sessao;
    if (emStandby) {
      // Carta parada na área sem match: o painel parou de enviar antes do TEMPO_VALIDACAO_MS, avisa mesmo assim
      setTimeout(() => avisarNaoReconhecida(socket.data.roomId, rajada), ESPERA_RESPOSTAS_MS);
      // Para calibrar MIN_PONTOS_CARTA: mão/mesa vs. carta na sua webcam
      console.log(`[${socket.data.roomId}] rajada encerrada: maxPontos=${rajada.maxPontos} maxScore=${rajada.maxScore} reconheceu=${rajada.reconheceu}`);
    } else {
      Object.assign(rajada, { inicioSemMatch: null, avisou: false, maxPontos: 0, maxScore: 0, reconheceu: false });
    }
  });

  socket.on('disconnect', () => {
    const { roomId, clientType } = socket.data;
    const sessao = sessoesAtivas.get(roomId);
    if (!sessao || !(clientType in sessao.conexoes)) return;
    sessao.conexoes[clientType]--;
    if (clientType === 'painel' && !sessao.conexoes.painel) sessao.modoAtual = 'standby';
    // Painel e overlay fechados: flush final no banco e libera a RAM
    if (!sessao.conexoes.painel && !sessao.conexoes.overlay) encerrarSessao(roomId);
  });
});

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------
// Contingência quando a câmera não reconhece. `chave` não está no contrato do doc (§3),
// mas sem ela qualquer um dispararia cartas no overlay de qualquer streamer.
// Busca no catálogo inteiro. `carta_id` (no lugar de `numero`) é o desempate escolhido pelo streamer após um 409.
// POST: dispara a carta no overlay e soma no contador (efeito colateral), e o token não vai para URL/logs.
fastify.post('/api/buscar-manual', async (req, reply) => {
  const { numero, carta_id: cartaId, chave } = req.body || {};
  if (!numero && !cartaId) return reply.code(400).send({ erro: 'numero (ou carta_id) é obrigatório' });
  if (excedeuTokenErradoPorIp.consultar(req.ip)) return reply.code(429).send({ erro: 'Muitas tentativas. Espere 15 minutos.' });
  const streamer = await streamerDoToken(chave);
  if (!streamer) {
    excedeuTokenErradoPorIp(req.ip);
    return reply.code(403).send({ erro: 'Acesso negado' });
  }
  const streamerId = streamer.id;

  // Aceita "199", "199/165" ou "025", sem zeros à esquerda. O total depois da barra só filtra se os dois lados
  // tiverem um: "199/165" separa a 151 de outras coleções com uma carta 199.
  const { rows } = await db.query(
    `SELECT c.id, c.colecao_id, c.numero, c.nome, c.raridade, c.url_imagem, co.nome AS colecao_nome
     FROM cartas c JOIN colecoes co ON co.id = c.colecao_id
     WHERE CASE WHEN $1::text IS NOT NULL THEN c.id = $1 ELSE
           ltrim(split_part(c.numero, '/', 1), '0') = ltrim(split_part($2, '/', 1), '0')
       AND (split_part(c.numero, '/', 2) = '' OR split_part($2, '/', 2) = ''
            OR ltrim(split_part(c.numero, '/', 2), '0') = ltrim(split_part($2, '/', 2), '0')) END
     ORDER BY c.id LIMIT 10`,
    [cartaId || null, String(numero || '').trim()]);
  if (!rows[0]) return reply.code(404).send({ erro: `Carta ${numero || cartaId} não encontrada` });
  if (rows.length > 1) {
    const opcoes = rows.map((r) => ({ id: r.id, rotulo: `${r.nome} ${r.numero} (${r.colecao_nome})` }));
    return reply.code(409).send({ erro: 'Mais de uma carta com esse número. Escolha:', opcoes });
  }
  delete rows[0].colecao_nome;

  const sessao = sessoesAtivas.get(streamerId);
  if (sessao) sessao.totalBuscasManuais++;
  await exibirCarta(streamerId, rows[0], 'busca_manual');
  return rows[0];
});

// Preview da landing page: vitrine sorteada a cada rodada do scraper (semente = horário do último swap do snapshot,
// então a seleção fica fixa o dia todo e só troca quando o preço troca). Sorteia RARIDADES_DEMO raridades e
// distribui CARTAS_DEMO entre elas em rodízio (2 de cada com 10/5; com menos raridades, as que existem completam).
// Público (só dados de catálogo); cache de 1 h no navegador.
const CARTAS_DEMO = 10;
const RARIDADES_DEMO = 5;
fastify.get('/api/cartas-demo', async (req, reply) => {
  const { rows } = await db.query(
    `WITH semente AS (SELECT max(ultima_atualizacao)::text AS s FROM precos_snapshot),
     base AS (
       SELECT c.id, c.nome, c.numero, c.raridade, c.url_imagem, p.preco_minimo, p.preco_medio
       FROM cartas c JOIN precos_snapshot p ON p.carta_id = c.id
       WHERE c.url_imagem LIKE '%/high.png' AND c.raridade IS NOT NULL AND c.raridade <> 'None'),
     raridades AS (
       SELECT raridade, md5(raridade || s) AS h FROM base, semente GROUP BY raridade, s ORDER BY h LIMIT $2),
     sorteio AS (
       SELECT b.*, r.h AS h_raridade,
              row_number() OVER (PARTITION BY b.raridade ORDER BY md5(b.id || s)) AS volta
       FROM base b JOIN raridades r USING (raridade), semente)
     SELECT nome, numero, raridade, replace(url_imagem, '/high.png', '/low.webp') AS url_imagem,
            preco_minimo::float, preco_medio::float
     FROM sorteio ORDER BY volta, h_raridade LIMIT $1`, [CARTAS_DEMO, RARIDADES_DEMO]);
  reply.header('cache-control', 'public, max-age=3600');
  return rows;
});

// ---------------------------------------------------------------------------
// Portal do Streamer (doc §9, Fase 6): conta por e-mail e senha.
// Login = Authorization Code + PKCE (o mesmo final dos logins Twitch/Kick/YouTube):
//   1. /auth/login confere os dados e devolve um código de uso único (60 s) preso ao desafio PKCE
//      (o cadastro por e-mail não entra direto: manda o link de confirmação, Fase 8)
//   2. /auth/token troca código + verificador pela sessão (cookie) e queima o código
// ---------------------------------------------------------------------------
const COOKIE_SESSAO = 'sessao';
const DURACAO_SESSAO_DIAS = 30;
const PRODUCAO = process.env.NODE_ENV === 'production';
const COOKIE_SEGURO = Boolean(TLS) || PRODUCAO; // em produção o TLS pode terminar no proxy (Fase 9)
const VALIDADE_CODIGO_S = 60;
const VERSAO_TERMOS = '2026-12-15'; // data da política em privacidade.html; mudou o texto → nova versão
const SENHA_MIN = 8;
const SENHA_MAX = 200; // scrypt de um corpo de 1 MB seria CPU de graça para quem quiser derrubar
const REGEX_EMAIL = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const excedeuLoginPorIp = contas.criarLimitador(20, 15 * 60_000);
const excedeuLoginPorEmail = contas.criarLimitador(10, 15 * 60_000);
const excedeuCadastroPorIp = contas.criarLimitador(5, 60 * 60_000);
const excedeuEsqueciPorIp = contas.criarLimitador(10, 15 * 60_000);
const excedeuEsqueciPorEmail = contas.criarLimitador(3, 60 * 60_000);
const excedeuReenvioVerificacao = contas.criarLimitador(1, 5 * 60_000); // por conta: login repetido não vira spam
const VALIDADE_VERIFICACAO_H = 24;
const VALIDADE_REDEFINICAO_H = 1;

// ---------------------------------------------------------------------------
// E-mails (Fase 8): SMTP_URL (dev: Mailpit do docker-compose, UI em http://localhost:8026)
// ---------------------------------------------------------------------------
const correio = nodemailer.createTransport(process.env.SMTP_URL || 'smtp://localhost:1026');
const REMETENTE = process.env.EMAIL_REMETENTE || 'TCG Scan <nao-responda@tcgscan.local>';

const LOGO_EMAIL = path.join(__dirname, '..', 'frontend', 'icons', 'simbolo.png');
const esc = (s) => String(s).replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);

// Esqueleto único dos e-mails (tema claro: o Outlook clareia fundos escuros e o resultado fica lavado): { titulo, paragrafos: [], botao?: {texto, url}, nota? } → texto puro + HTML.
// HTML em tabelas com estilo inline (clientes de e-mail ignoram <style>/CSS moderno); logo anexada por CID,
// então aparece também no dev (localhost não é acessível pelo Gmail).
function montarEmail({ titulo, paragrafos, botao, nota }) {
  const texto = ['Olá!', ...paragrafos, ...(botao ? [`${botao.texto}: ${botao.url}`] : []), ...(nota ? [nota] : []), '— TCG Scan']
    .join('\n\n');
  const pilha = "'Onest',Segoe UI,Helvetica,Arial,sans-serif";
  const fonte = `font-family:${pilha}`;
  const p = (t, cor = '#374151', tam = 15) => `<p style="margin:0 0 16px;${fonte};font-size:${tam}px;line-height:1.6;color:${cor}">${esc(t)}</p>`;
  const html = `<!doctype html><html lang="pt-BR"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<meta name="color-scheme" content="light only"><meta name="supported-color-schemes" content="light"><title>${esc(titulo)}</title></head>
<body style="margin:0;padding:0;background:#f3f4f6;color-scheme:light only">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="background:#f3f4f6"><tr><td align="center" style="padding:32px 16px">
<table role="presentation" width="100%" cellpadding="0" cellspacing="0" style="max-width:560px">
<tr><td style="padding:0 0 20px">
  <img src="cid:logo-tcg" width="32" height="32" alt="" style="vertical-align:middle;border:0">
  <span style="vertical-align:middle;margin-left:10px;font-family:'Space Grotesk',${pilha};font-size:18px;font-weight:700;color:#111827">TCG Scan</span>
</td></tr>
<tr><td style="background:#ffffff;border:1px solid #e5e7eb;border-top:3px solid #f59e0b;border-radius:8px;padding:32px 28px">
  <h1 style="margin:0 0 20px;font-family:'Space Grotesk',${pilha};font-size:22px;line-height:1.3;color:#111827">${esc(titulo)}</h1>
  ${paragrafos.map((t) => p(t)).join('\n  ')}
  ${botao ? `<table role="presentation" cellpadding="0" cellspacing="0" style="margin:8px 0 24px"><tr><td style="background:#f59e0b;border-radius:6px">
    <a href="${esc(botao.url)}" style="display:inline-block;padding:13px 26px;${fonte};font-size:15px;font-weight:700;color:#111827;text-decoration:none">${esc(botao.texto)}</a>
  </td></tr></table>
  ${p('Se o botão não funcionar, copie e cole este endereço no navegador:', '#6b7280', 13)}
  <p style="margin:0 0 16px;font-family:Consolas,Menlo,monospace;font-size:12px;line-height:1.5;word-break:break-all"><a href="${esc(botao.url)}" style="color:#b45309">${esc(botao.url)}</a></p>` : ''}
  ${nota ? `<div style="border-top:1px solid #e5e7eb;padding-top:16px;margin-top:8px">${p(nota, '#6b7280', 13)}</div>` : ''}
</td></tr>
<tr><td style="padding:20px 4px 0;${fonte};font-size:12px;line-height:1.5;color:#6b7280">
  Você recebeu este e-mail por causa de uma ação na sua conta do TCG Scan.<br>
  <a href="${esc(URL_PUBLICA)}" style="color:#6b7280">${esc(URL_PUBLICA.replace(/^https?:\/\//, ''))}</a>
</td></tr>
</table></td></tr></table></body></html>`;
  return { texto, html };
}

// Não derruba a requisição: falha só vai para o log (sem o destinatário, que é dado pessoal). As rotas não esperam;
// a promessa (true = enviado) serve para quem envia em lote (avisarPoliticaNova).
function enviarEmail(para, assunto, conteudo) {
  const { texto, html } = montarEmail(conteudo);
  return correio.sendMail({
    from: REMETENTE, to: para, subject: assunto, text: texto, html,
    attachments: [{ filename: 'tcg-scan.png', path: LOGO_EMAIL, cid: 'logo-tcg' }],
  }).then(() => true, (err) => {
    console.error(`Falha ao enviar e-mail "${assunto}":`, err.message);
    return false;
  });
}

// Link de uso único (tokens_email guarda só o hash). Emitir um novo invalida o anterior do mesmo tipo.
async function emitirTokenEmail(streamerId, tipo, validadeHoras) {
  const token = contas.novoToken();
  await db.query(
    `DELETE FROM tokens_email WHERE expira_em < CURRENT_TIMESTAMP OR (streamer_id = $1 AND tipo = $2 AND usado_em IS NULL)`,
    [streamerId, tipo]);
  await db.query(
    `INSERT INTO tokens_email (token_hash, streamer_id, tipo, expira_em)
     VALUES ($1, $2, $3, CURRENT_TIMESTAMP + make_interval(hours => $4))`,
    [contas.sha256(token), streamerId, tipo, validadeHoras]);
  return token;
}

// Queima o token (atômico, como o código de login) e devolve o dono, ou null se inválido/expirado/usado
async function usarTokenEmail(token, tipo) {
  if (typeof token !== 'string' || token.length > 100) return null;
  const { rows } = await db.query(
    `UPDATE tokens_email SET usado_em = CURRENT_TIMESTAMP
     WHERE token_hash = $1 AND tipo = $2 AND usado_em IS NULL AND expira_em > CURRENT_TIMESTAMP
     RETURNING streamer_id`, [contas.sha256(token), tipo]);
  return rows[0]?.streamer_id || null;
}

async function enviarVerificacao(streamerId, email) {
  const token = await emitirTokenEmail(streamerId, 'verificar_email', VALIDADE_VERIFICACAO_H);
  enviarEmail(email, 'Confirme seu e-mail no TCG Scan', {
    titulo: 'Confirme seu e-mail',
    paragrafos: [`Para confirmar seu e-mail e ativar o login, use o botão abaixo. O link vale por ${VALIDADE_VERIFICACAO_H} horas.`],
    botao: { texto: 'Confirmar e-mail', url: `${URL_PUBLICA}/auth/verificar-email?token=${token}` },
    nota: 'Se você não criou uma conta no TCG Scan, ignore este e-mail.',
  });
}

// Chave de acesso dos links do Painel/OBS: o banco guarda o hash (o que o join-room compara) e uma cópia cifrada
function novaChave() {
  const chave = crypto.randomBytes(16).toString('hex');
  return { chave, hash: contas.sha256(chave), cifrada: cofre.cifrar(chave) };
}
const normalizarEmail = (email) => String(email || '').trim().toLowerCase();

async function emitirCodigo(streamerId, desafio) {
  const codigo = contas.novoToken();
  await db.query('DELETE FROM codigos_login WHERE expira_em < CURRENT_TIMESTAMP'); // faxina barata, sem CRON
  await db.query(
    `INSERT INTO codigos_login (codigo_hash, streamer_id, desafio_pkce, expira_em)
     VALUES ($1, $2, $3, CURRENT_TIMESTAMP + make_interval(secs => $4))`,
    [contas.sha256(codigo), streamerId, desafio, VALIDADE_CODIGO_S]);
  return codigo;
}

async function abrirSessao(reply, streamerId) {
  const token = contas.novoToken();
  await db.query('DELETE FROM sessoes_login WHERE expira_em < CURRENT_TIMESTAMP'); // faxina barata, sem CRON
  await db.query(
    `INSERT INTO sessoes_login (token_hash, streamer_id, expira_em)
     VALUES ($1, $2, CURRENT_TIMESTAMP + make_interval(days => $3))`,
    [contas.sha256(token), streamerId, DURACAO_SESSAO_DIAS]);
  reply.header('set-cookie', `${COOKIE_SESSAO}=${token}; Path=/; HttpOnly; SameSite=Lax; ` +
    `Max-Age=${DURACAO_SESSAO_DIAS * 86400}${COOKIE_SEGURO ? '; Secure' : ''}`);
}

// Recebe o cabeçalho Cookie (da requisição HTTP ou do handshake do socket)
// Contas com e-mail e senha trocam o nome do canal no máximo 1 vez neste intervalo (como o nome de usuário da Twitch)
const DIAS_TROCA_NOME = 60;

async function contaDaSessao(cabecalhoCookie) {
  const token = contas.lerCookie(cabecalhoCookie, COOKIE_SESSAO);
  if (!token) return null;
  const { rows } = await db.query(
    `SELECT s.id, s.nome_canal, s.email_cifrado, s.email_verificado, s.chave_cifrada, s.ativo, s.aprovado_em, s.avatar_url, s.admin,
            s.senha_hash IS NOT NULL AS tem_senha, s.termos_versao,
            -- segundos até poder trocar o nome de novo (<= 0 ou NULL = já pode); calculado no banco, sem fuso no Node
            EXTRACT(EPOCH FROM s.nome_canal_alterado_em + make_interval(days => ${DIAS_TROCA_NOME}) - CURRENT_TIMESTAMP)::int
              AS segundos_troca_nome
     FROM sessoes_login l JOIN streamers s ON s.id = l.streamer_id
     WHERE l.token_hash = $1 AND l.expira_em > CURRENT_TIMESTAMP`, [contas.sha256(token)]);
  return rows[0] || null;
}

const eAdmin = (conta) => Boolean(conta?.admin && conta.ativo);
// Política mudou desde o aceite (ou conta criada pelo admin, que nunca aceitou): conta.html pede o novo aceite
// e os links ficam escondidos até lá. Painel e OBS já abertos continuam funcionando (não derruba live).
const termosPendentes = (conta) => conta.termos_versao !== VERSAO_TERMOS;

// Status derivado (doc §9.3): sem aprovação = pendente; aprovado e ativo = ativo; aprovado e inativo = desativado
const statusConta = (s) => (!s.aprovado_em ? 'pendente' : s.ativo ? 'ativo' : 'desativado');

fastify.post('/auth/cadastro', async (req, reply) => {
  const { nome_canal: nomeCanal, email: emailBruto, senha, aceite_termos: aceite } = req.body || {};
  const email = normalizarEmail(emailBruto);
  if (!nomeCanal || typeof nomeCanal !== 'string' || !nomeCanal.trim() || nomeCanal.trim().length > 100) {
    return reply.code(400).send({ erro: 'Nome do canal obrigatório (até 100 caracteres)' });
  }
  if (email.length > 255 || !REGEX_EMAIL.test(email)) return reply.code(400).send({ erro: 'E-mail inválido' });
  if (typeof senha !== 'string' || senha.length < SENHA_MIN || senha.length > SENHA_MAX) {
    return reply.code(400).send({ erro: `A senha precisa ter de ${SENHA_MIN} a ${SENHA_MAX} caracteres` });
  }
  if (aceite !== true) return reply.code(400).send({ erro: 'É preciso aceitar a Política de Privacidade' });
  if (excedeuCadastroPorIp(req.ip)) return reply.code(429).send({ erro: 'Muitos cadastros deste endereço. Tente mais tarde.' });

  let id;
  try {
    const { hash, cifrada } = novaChave();
    // id = UUID gerado pelo banco (006_id_uuid.sql); e-mail repetido estoura 23505
    const { rows } = await db.query(
      `INSERT INTO streamers (nome_canal, chave_hash, chave_cifrada, email_cifrado, email_indice, senha_hash,
                              termos_versao, termos_aceitos_em)
       VALUES ($1, $2, $3, $4, $5, $6, $7, CURRENT_TIMESTAMP) RETURNING id`,
      [nomeCanal.trim(), hash, cifrada, cofre.cifrar(email), cofre.indice(email), await contas.hashSenha(senha),
        VERSAO_TERMOS]);
    id = rows[0].id;
  } catch (err) {
    if (err.code !== '23505') throw err;
    // E-mail já tem conta: resposta idêntica à do cadastro novo (não revela quem está cadastrado); o dono é avisado
    enviarEmail(email, 'Tentativa de cadastro com seu e-mail no TCG Scan', {
      titulo: 'Tentativa de cadastro',
      paragrafos: ['Alguém tentou criar uma conta no TCG Scan com este e-mail, que já tem conta.',
        'Se foi você e esqueceu a senha, é só redefini-la.'],
      botao: { texto: 'Redefinir senha', url: `${URL_PUBLICA}/?esqueci=1` },
      nota: 'Se não foi você, ignore este e-mail. Nada mudou na sua conta.',
    });
    return reply.code(202).send({ mensagem: MENSAGEM_CADASTRO });
  }
  await enviarVerificacao(id, email);
  return reply.code(202).send({ mensagem: MENSAGEM_CADASTRO });
});
const MENSAGEM_CADASTRO = 'Enviamos um link de confirmação para o seu e-mail. Confirme para poder entrar.';

fastify.post('/auth/login', async (req, reply) => {
  const { email: emailBruto, senha, desafio } = req.body || {};
  const email = normalizarEmail(emailBruto);
  if (typeof senha !== 'string' || !email || senha.length > SENHA_MAX) return reply.code(400).send({ erro: 'Informe e-mail e senha' });
  if (!contas.REGEX_DESAFIO_PKCE.test(desafio || '')) return reply.code(400).send({ erro: 'Desafio PKCE inválido' });
  if (excedeuLoginPorIp(req.ip) || excedeuLoginPorEmail(email)) {
    return reply.code(429).send({ erro: 'Muitas tentativas. Espere 15 minutos.' });
  }
  const { rows } = await db.query(
    'SELECT id, senha_hash, email_verificado FROM streamers WHERE email_indice = $1', [cofre.indice(email)]);
  // Mesma mensagem e mesmo custo de scrypt com ou sem conta: não revela quais e-mails existem
  if (!(await contas.senhaConfere(senha, rows[0]?.senha_hash))) return reply.code(401).send({ erro: 'E-mail ou senha incorretos' });
  // Senha certa e e-mail não confirmado: só quem sabe a senha chega aqui, então dá para dizer o motivo e reenviar o link
  if (!rows[0].email_verificado) {
    if (!excedeuReenvioVerificacao(rows[0].id)) await enviarVerificacao(rows[0].id, email);
    return reply.code(403).send({ erro: 'Confirme seu e-mail para entrar. Enviamos um link novo (veja também o spam).' });
  }
  return { codigo: await emitirCodigo(rows[0].id, desafio) };
});

// Troca o código pela sessão. O UPDATE ... WHERE usado_em IS NULL é atômico: duas trocas simultâneas do mesmo código,
// só uma vence. Verificador errado também queima o código (quem interceptou não tem segunda chance).
fastify.post('/auth/token', async (req, reply) => {
  const { codigo, verificador } = req.body || {};
  if (typeof codigo !== 'string' || codigo.length > 100) return reply.code(400).send({ erro: 'Código inválido ou expirado' });
  const { rows } = await db.query(
    `UPDATE codigos_login SET usado_em = CURRENT_TIMESTAMP
     WHERE codigo_hash = $1 AND usado_em IS NULL AND expira_em > CURRENT_TIMESTAMP
     RETURNING streamer_id, desafio_pkce`, [contas.sha256(codigo)]);
  if (!rows[0] || !contas.pkceConfere(verificador, rows[0].desafio_pkce)) {
    return reply.code(400).send({ erro: 'Código inválido ou expirado' });
  }
  await abrirSessao(reply, rows[0].streamer_id);
  return { ok: true };
});

fastify.get('/auth/verificar-email', async (req, reply) => {
  const streamerId = await usarTokenEmail(req.query.token, 'verificar_email');
  if (!streamerId) {
    return reply.redirect(`/?erro=${encodeURIComponent('Link de confirmação inválido ou expirado. Entre com e-mail e senha para receber outro.')}`);
  }
  await db.query('UPDATE streamers SET email_verificado = TRUE WHERE id = $1', [streamerId]);
  return reply.redirect(`/?aviso=${encodeURIComponent('E-mail confirmado. Entre com seu e-mail e senha.')}`);
});

// Sempre a mesma resposta, com ou sem conta. Só conta com senha (as só-OAuth não têm e-mail).
fastify.post('/auth/esqueci-senha', async (req, reply) => {
  const email = normalizarEmail(req.body?.email);
  if (!email || email.length > 255) return reply.code(400).send({ erro: 'Informe o e-mail' });
  if (excedeuEsqueciPorIp(req.ip)) return reply.code(429).send({ erro: 'Muitas tentativas. Espere 15 minutos.' });
  const mensagem = 'Se houver uma conta com esse e-mail, enviamos um link para redefinir a senha (válido por 1 hora).';
  if (excedeuEsqueciPorEmail(email)) return { mensagem }; // silencioso: o limite por e-mail também não pode revelar a conta
  const { rows } = await db.query(
    'SELECT id FROM streamers WHERE email_indice = $1 AND senha_hash IS NOT NULL', [cofre.indice(email)]);
  if (rows[0]) {
    const token = await emitirTokenEmail(rows[0].id, 'redefinir_senha', VALIDADE_REDEFINICAO_H);
    enviarEmail(email, 'Redefinir sua senha no TCG Scan', {
      titulo: 'Redefinir sua senha',
      paragrafos: [`Para criar uma senha nova, use o botão abaixo. O link vale por ${VALIDADE_REDEFINICAO_H} hora e só pode ser usado uma vez.`],
      botao: { texto: 'Criar senha nova', url: `${URL_PUBLICA}/redefinir-senha?token=${token}` },
      nota: 'Se você não pediu, ignore este e-mail: sua senha continua a mesma.',
    });
  }
  return { mensagem };
});

// Senha nova derruba todas as sessões (doc §9.4) e confirma o e-mail (quem abriu o link é o dono da caixa)
fastify.post('/auth/redefinir-senha', async (req, reply) => {
  const { token, senha } = req.body || {};
  if (typeof senha !== 'string' || senha.length < SENHA_MIN || senha.length > SENHA_MAX) {
    return reply.code(400).send({ erro: `A senha precisa ter de ${SENHA_MIN} a ${SENHA_MAX} caracteres` });
  }
  const streamerId = await usarTokenEmail(token, 'redefinir_senha');
  if (!streamerId) return reply.code(400).send({ erro: 'Link inválido, expirado ou já usado. Peça outro em "Esqueci minha senha".' });
  await db.query('UPDATE streamers SET senha_hash = $1, email_verificado = TRUE WHERE id = $2',
    [await contas.hashSenha(senha), streamerId]);
  await db.query('DELETE FROM sessoes_login WHERE streamer_id = $1', [streamerId]);
  return { mensagem: 'Senha alterada. Entre com a senha nova.' };
});

fastify.post('/auth/logout', async (req, reply) => {
  const token = contas.lerCookie(req.headers.cookie, COOKIE_SESSAO);
  if (token) await db.query('DELETE FROM sessoes_login WHERE token_hash = $1', [contas.sha256(token)]);
  reply.header('set-cookie', `${COOKIE_SESSAO}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0`);
  return { ok: true };
});

// ---------------------------------------------------------------------------
// Login com provedores OAuth (doc §9.4, Fases 7, 7b e 7c): Twitch, Kick e YouTube
//   GET /auth/:provedor?modo=entrar|cadastrar|vincular&desafio=<PKCE>&aceite=1
//     → cookie oauth_estado (state anti-CSRF + modo + desafio) e redireciona para o provedor
//   GET /auth/:provedor/callback?code&state
//     → confere o state, troca o code no provedor (servidor↔provedor, com o secret), lê o usuário e:
//       entrar/cadastrar: acha ou cria a conta e emite o NOSSO código de uso único → /?codigo= (a página faz /auth/token)
//       vincular: liga o provedor à conta da sessão atual → /conta
// O token do provedor só serve para ler o usuário e é descartado: do provedor ficam só id, login, avatar e e-mail
// (cifrado em contas_externas, oferecido ao desconectar o provedor de uma conta sem senha).
// pkce: true = PKCE também entre o servidor e o provedor (Kick exige; YouTube usa); o verificador vai no cookie oauth_estado
// (HttpOnly), nunca na URL. emailVerificado: o provedor só devolve e-mail verificado (senão o desvincular pede código).
// ---------------------------------------------------------------------------
const COOKIE_OAUTH = 'oauth_estado';
const VALIDADE_ESTADO_OAUTH_S = 600;
const TIMEOUT_PROVEDOR_MS = 10_000;
const PROVEDORES = {
  twitch: {
    nome: 'Twitch',
    artigo: 'a', // 'a Twitch', 'o YouTube': as mensagens usam
    clientId: process.env.TWITCH_CLIENT_ID,
    clientSecret: process.env.TWITCH_CLIENT_SECRET,
    urlAutorizacao: 'https://id.twitch.tv/oauth2/authorize',
    urlToken: 'https://id.twitch.tv/oauth2/token',
    scope: 'user:read:email', // id/login/nome/avatar não pedem scope; o e-mail sim (a Twitch só devolve e-mail verificado)
    emailVerificado: true,
    async lerUsuario(accessToken, clientId) {
      const resp = await fetch('https://api.twitch.tv/helix/users', {
        headers: { authorization: `Bearer ${accessToken}`, 'client-id': clientId },
        signal: AbortSignal.timeout(TIMEOUT_PROVEDOR_MS),
      });
      if (!resp.ok) throw new Error(`helix/users respondeu ${resp.status}`);
      const u = (await resp.json()).data?.[0];
      if (!u) throw new Error('helix/users sem usuário');
      const email = normalizarEmail(u.email);
      return { idExterno: u.id, login: u.login, nome: u.display_name || u.login, avatar: u.profile_image_url,
        email: REGEX_EMAIL.test(email) && email.length <= 255 ? email : null };
    },
  },
  // docs.kick.com (conferido em 01/12/2026): PKCE obrigatório, client_secret também; user:read traz o e-mail, sem
  // dizer se é verificado. A API não tem login separado do nome: o slug do canal é o próprio nome.
  kick: {
    nome: 'Kick',
    artigo: 'a',
    clientId: process.env.KICK_CLIENT_ID,
    clientSecret: process.env.KICK_CLIENT_SECRET,
    urlAutorizacao: 'https://id.kick.com/oauth/authorize',
    urlToken: 'https://id.kick.com/oauth/token',
    scope: 'user:read',
    pkce: true,
    emailVerificado: false,
    async lerUsuario(accessToken) {
      const resp = await fetch('https://api.kick.com/public/v1/users', {
        headers: { authorization: `Bearer ${accessToken}` },
        signal: AbortSignal.timeout(TIMEOUT_PROVEDOR_MS),
      });
      if (!resp.ok) throw new Error(`public/v1/users respondeu ${resp.status}`);
      const u = (await resp.json()).data?.[0];
      if (!u?.user_id || !u.name) throw new Error('public/v1/users sem usuário');
      const email = normalizarEmail(u.email);
      return { idExterno: String(u.user_id), login: u.name, nome: u.name, avatar: u.profile_picture || null,
        email: REGEX_EMAIL.test(email) && email.length <= 255 ? email : null };
    },
  },
  // Google OAuth 2.0 + OpenID: youtube.readonly é scope sensível (até o Google verificar o app: aviso de "app não
  // verificado" e no máximo 100 usuários). id_externo = id do canal (UC...): numa conta Google com vários canais
  // (contas de marca) o Google pede para escolher um, e cada canal vira uma conta externa própria.
  youtube: {
    nome: 'YouTube',
    artigo: 'o',
    // A tela do Google descreve tudo que youtube.readonly libera (vídeos, playlists, atividade) e o texto não muda no
    // Google Cloud: o portal mostra este aviso junto do botão para o streamer saber o que de fato é lido
    aviso: 'O Google vai pedir para ver sua conta do YouTube e mostrar tudo o que essa permissão libera. O TCG Scan lê só o nome e a foto do canal: nada de vídeos, playlists ou atividade. Marque a caixa do YouTube na tela do Google para continuar.',
    clientId: process.env.YOUTUBE_CLIENT_ID,
    clientSecret: process.env.YOUTUBE_CLIENT_SECRET,
    urlAutorizacao: 'https://accounts.google.com/o/oauth2/v2/auth',
    urlToken: 'https://oauth2.googleapis.com/token',
    scope: 'openid email https://www.googleapis.com/auth/youtube.readonly',
    pkce: true,
    emailVerificado: true, // só guarda e-mail com email_verified = true
    async lerUsuario(accessToken) {
      const opcoes = { headers: { authorization: `Bearer ${accessToken}` }, signal: AbortSignal.timeout(TIMEOUT_PROVEDOR_MS) };
      const [respCanal, respPerfil] = await Promise.all([
        fetch('https://www.googleapis.com/youtube/v3/channels?part=snippet&mine=true', opcoes),
        fetch('https://openidconnect.googleapis.com/v1/userinfo', opcoes),
      ]);
      // 403 = o usuário desmarcou a caixa do YouTube na tela do Google (consentimento granular): token sem o scope
      if (respCanal.status === 403) throw new ErroProvedor('Para entrar com o YouTube, marque a caixa "Visualize sua conta do YouTube" na tela do Google. O TCG Scan lê só o nome e a foto do canal.');
      if (!respCanal.ok) throw new Error(`youtube/v3/channels respondeu ${respCanal.status}`);
      const canal = (await respCanal.json()).items?.[0];
      if (!canal?.id) throw new ErroProvedor('Esta conta Google não tem canal no YouTube');
      const perfil = respPerfil.ok ? await respPerfil.json() : {};
      const email = perfil.email_verified === true ? normalizarEmail(perfil.email) : '';
      const nome = canal.snippet?.title || canal.id;
      const avatar = canal.snippet?.thumbnails?.medium?.url || canal.snippet?.thumbnails?.default?.url || null;
      return { idExterno: canal.id, login: canal.snippet?.customUrl || nome, nome, avatar,
        email: REGEX_EMAIL.test(email) && email.length <= 255 ? email : null };
    },
  },
};
// Erro com mensagem para mostrar ao usuário (o resto vira "Não foi possível falar com o provedor")
class ErroProvedor extends Error {}
const provedorConfigurado = (p) => Boolean(p?.clientId && p.clientSecret);
const provedoresAtivos = () => Object.entries(PROVEDORES).filter(([, p]) => provedorConfigurado(p)).map(([id, p]) => ({ id, nome: p.nome, artigo: p.artigo, aviso: p.aviso }));
fastify.get('/auth/provedores', async () => provedoresAtivos()); // o portal só mostra botão de provedor configurado
const urlRetorno = (provedor) => `${URL_PUBLICA}/auth/${provedor}/callback`; // registrar igual no provedor

function voltarComErro(reply, destino, erro) {
  reply.header('set-cookie', `${COOKIE_OAUTH}=; Path=/auth; HttpOnly; SameSite=Lax; Max-Age=0`);
  return reply.redirect(`${destino}?erro=${encodeURIComponent(erro)}`);
}

fastify.get('/auth/:provedor', async (req, reply) => {
  const nome = req.params.provedor;
  const provedor = Object.hasOwn(PROVEDORES, nome) ? PROVEDORES[nome] : null;
  const { modo = 'entrar', desafio = '', aceite } = req.query;
  const destinoErro = modo === 'vincular' ? '/conta' : '/';
  if (!provedor) return reply.code(404).send();
  if (!provedorConfigurado(provedor)) return voltarComErro(reply, destinoErro, `Login com ${provedor.nome} ainda não está configurado no servidor`);
  if (!['entrar', 'cadastrar', 'vincular'].includes(modo)) return voltarComErro(reply, destinoErro, 'Modo inválido');
  if (modo !== 'vincular' && !contas.REGEX_DESAFIO_PKCE.test(desafio)) return voltarComErro(reply, destinoErro, 'Desafio PKCE inválido');
  if (modo === 'cadastrar' && aceite !== '1') return voltarComErro(reply, destinoErro, 'É preciso aceitar a Política de Privacidade');

  const state = contas.novoToken();
  const verificador = provedor.pkce ? contas.novoToken() : ''; // PKCE servidor↔provedor, separado do desafio da página
  // Lax: o cookie volta no redirecionamento do provedor (navegação GET de topo), mas não em requisições de outros sites
  reply.header('set-cookie', `${COOKIE_OAUTH}=${state}.${modo}.${desafio}.${verificador}; Path=/auth; HttpOnly; SameSite=Lax; ` +
    `Max-Age=${VALIDADE_ESTADO_OAUTH_S}${COOKIE_SEGURO ? '; Secure' : ''}`);
  const url = new URL(provedor.urlAutorizacao);
  url.search = new URLSearchParams({
    client_id: provedor.clientId, redirect_uri: urlRetorno(nome), response_type: 'code', scope: provedor.scope, state,
    ...(provedor.pkce && { code_challenge: contas.desafioPkce(verificador), code_challenge_method: 'S256' }),
  });
  return reply.redirect(url.toString());
});

fastify.get('/auth/:provedor/callback', async (req, reply) => {
  const nome = req.params.provedor;
  const provedor = Object.hasOwn(PROVEDORES, nome) ? PROVEDORES[nome] : null;
  if (!provedor || !provedorConfigurado(provedor)) return reply.code(404).send();
  const [stateCookie, modo, desafio, verificador] = (contas.lerCookie(req.headers.cookie, COOKIE_OAUTH) || '').split('.');
  const destinoErro = modo === 'vincular' ? '/conta' : '/';
  const { code, state, error: erroProvedor } = req.query;
  if (erroProvedor) return voltarComErro(reply, destinoErro, `Login com ${provedor.nome} cancelado`);
  // State diferente do cookie = resposta que não começou neste navegador (CSRF) ou cookie expirado (10 min)
  if (!stateCookie || typeof state !== 'string' || !crypto.timingSafeEqual(
    Buffer.from(contas.sha256(stateCookie)), Buffer.from(contas.sha256(state)))) {
    return voltarComErro(reply, destinoErro, 'Sessão de login expirada. Tente de novo.');
  }

  let usuario;
  try {
    const resp = await fetch(provedor.urlToken, {
      method: 'POST',
      body: new URLSearchParams({
        client_id: provedor.clientId, client_secret: provedor.clientSecret, code: String(code || ''),
        grant_type: 'authorization_code', redirect_uri: urlRetorno(nome),
        ...(provedor.pkce && { code_verifier: verificador || '' }),
      }),
      signal: AbortSignal.timeout(TIMEOUT_PROVEDOR_MS),
    });
    if (!resp.ok) throw new Error(`token respondeu ${resp.status}`);
    const { access_token: accessToken } = await resp.json();
    usuario = await provedor.lerUsuario(accessToken, provedor.clientId);
  } catch (err) {
    if (err instanceof ErroProvedor) return voltarComErro(reply, destinoErro, err.message);
    console.error(`OAuth ${nome}:`, err.message);
    return voltarComErro(reply, destinoErro, `Não foi possível falar com ${provedor.nome}. Tente de novo.`);
  }
  reply.header('set-cookie', `${COOKIE_OAUTH}=; Path=/auth; HttpOnly; SameSite=Lax; Max-Age=0`);
  const emailCifrado = usuario.email ? cofre.cifrar(usuario.email) : null;

  const { rows: ligada } = await db.query(
    'SELECT streamer_id FROM contas_externas WHERE provedor = $1 AND id_externo = $2', [nome, usuario.idExterno]);

  if (modo === 'vincular') {
    const conta = await contaDaSessao(req.headers.cookie);
    if (!conta) return voltarComErro(reply, '/', `Entre na sua conta antes de conectar ${provedor.artigo} ${provedor.nome}`);
    if (ligada[0] && ligada[0].streamer_id !== conta.id) {
      return voltarComErro(reply, '/conta', `Esta conta d${provedor.artigo} ${provedor.nome} já está ligada a outro usuário`);
    }
    try {
      await db.query(
        `INSERT INTO contas_externas (provedor, id_externo, streamer_id, login, email_cifrado) VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (provedor, id_externo) DO UPDATE SET login = EXCLUDED.login, email_cifrado = EXCLUDED.email_cifrado`,
        [nome, usuario.idExterno, conta.id, usuario.login, emailCifrado]);
    } catch (err) {
      if (err.code !== '23505') throw err; // UNIQUE (streamer_id, provedor): já tem outra conta desse provedor
      return voltarComErro(reply, '/conta', `Sua conta já tem outra conta d${provedor.artigo} ${provedor.nome} conectada`);
    }
    await db.query('UPDATE streamers SET avatar_url = COALESCE(avatar_url, $1) WHERE id = $2', [usuario.avatar, conta.id]);
    return reply.redirect('/conta?vinculado=1');
  }

  let streamerId = ligada[0]?.streamer_id;
  if (streamerId) {
    // Mantém login, avatar e nome em dia (o streamer pode ter trocado no provedor). O nome só em conta criada pelo
    // provedor (sem senha): quem tem e-mail e senha escolhe o próprio nome em conta.html. O id nunca muda (vai nos links).
    await db.query('UPDATE contas_externas SET login = $1, email_cifrado = $2 WHERE provedor = $3 AND id_externo = $4',
      [usuario.login, emailCifrado, nome, usuario.idExterno]);
    await db.query(
      'UPDATE streamers SET avatar_url = $1, nome_canal = CASE WHEN senha_hash IS NULL THEN $2 ELSE nome_canal END WHERE id = $3',
      [usuario.avatar, usuario.nome.slice(0, 100), streamerId]);
  } else {
    // Conta nova só com o aceite da política, dado na aba "Criar conta" antes de ir para o provedor
    if (modo !== 'cadastrar') {
      return voltarComErro(reply, '/', `Nenhuma conta ligada a esta conta d${provedor.artigo} ${provedor.nome}. Use a aba "Criar conta".`);
    }
    streamerId = await criarContaOAuth(nome, usuario);
  }
  const codigo = await emitirCodigo(streamerId, desafio);
  return reply.redirect(`/?codigo=${encodeURIComponent(codigo)}`);
});

async function criarContaOAuth(provedor, usuario) {
  const { hash, cifrada } = novaChave();
  const cliente = await db.connect();
  try {
    await cliente.query('BEGIN');
    // Conta nova sempre (id = UUID do banco): nunca junta contas pelo nome (doc §9.3)
    const { rows } = await cliente.query(
      `INSERT INTO streamers (nome_canal, chave_hash, chave_cifrada, avatar_url, termos_versao, termos_aceitos_em)
       VALUES ($1, $2, $3, $4, $5, CURRENT_TIMESTAMP) RETURNING id`,
      [usuario.nome.slice(0, 100), hash, cifrada, usuario.avatar, VERSAO_TERMOS]);
    const id = rows[0].id;
    await cliente.query('INSERT INTO contas_externas (provedor, id_externo, streamer_id, login, email_cifrado) VALUES ($1, $2, $3, $4, $5)',
      [provedor, usuario.idExterno, id, usuario.login, usuario.email ? cofre.cifrar(usuario.email) : null]);
    await cliente.query('COMMIT');
    return id;
  } catch (err) {
    await cliente.query('ROLLBACK');
    throw err;
  } finally {
    cliente.release();
  }
}

fastify.get('/api/conta', async (req, reply) => {
  const conta = await contaDaSessao(req.headers.cookie);
  if (!conta) return reply.code(401).send({ erro: 'Não autenticado' });
  const status = statusConta(conta);
  const { rows: externas } = await db.query(
    'SELECT provedor, login, email_cifrado FROM contas_externas WHERE streamer_id = $1 ORDER BY provedor', [conta.id]);
  return {
    estatisticas: await estatisticasDoStreamer(conta.id),
    // e-mail do provedor: o modal de desconectar oferece ele como e-mail da conta
    contas_externas: externas.map(({ email_cifrado: e, ...x }) => ({ ...x, email: cofre.decifrar(e) })),
    provedores: provedoresAtivos(),
    id: conta.id, nome_canal: conta.nome_canal, email: cofre.decifrar(conta.email_cifrado),
    email_verificado: conta.email_verificado, avatar_url: conta.avatar_url, status, admin: eAdmin(conta),
    // Só conta com e-mail e senha edita o nome; null = pode trocar agora
    nome_canal_editavel: conta.tem_senha,
    nome_canal_liberado_em: conta.segundos_troca_nome > 0 ? new Date(Date.now() + conta.segundos_troca_nome * 1000).toISOString() : null,
    tem_senha: conta.tem_senha,
    termos_pendentes: termosPendentes(conta), termos_versao: VERSAO_TERMOS,
    // Links (com a chave) só para conta liberada e com a política atual aceita
    links: status === 'ativo' && !termosPendentes(conta)
      ? linksDoStreamer(URL_PUBLICA, conta.nome_canal, cofre.decifrar(conta.chave_cifrada)) : null,
  };
});

// Novo aceite da Política de Privacidade (VERSAO_TERMOS mudou). `versao` = a que a página mostrou: se a política
// mudar de novo entre abrir a página e clicar, o aceite não vale para um texto que a pessoa não viu.
fastify.post('/api/conta/aceitar-termos', async (req, reply) => {
  const conta = await contaDaSessao(req.headers.cookie);
  if (!conta) return reply.code(401).send({ erro: 'Não autenticado' });
  if (req.body?.versao !== VERSAO_TERMOS) return reply.code(409).send({ erro: 'A política mudou de novo. Recarregue a página.' });
  await db.query('UPDATE streamers SET termos_versao = $1, termos_aceitos_em = CURRENT_TIMESTAMP WHERE id = $2',
    [VERSAO_TERMOS, conta.id]);
  return { ok: true };
});

// Exclusão da conta pelo próprio usuário (LGPD art. 18, VI). Confirmação: a senha (conta com senha) ou o nome do
// canal digitado (conta só-OAuth: refazer o OAuth só para isso não vale o fluxo). Apaga a conta e tudo que a
// identifica (sessões, códigos, tokens de e-mail e contas externas saem pelo ON DELETE CASCADE); a telemetria
// (sessoes_uso, logs_calibragem) fica anonimizada, com streamer_id NULL (política, §6).
const excedeuExclusaoPorConta = contas.criarLimitador(5, 15 * 60_000);
fastify.post('/api/conta/excluir', async (req, reply) => {
  const conta = await contaDaSessao(req.headers.cookie);
  if (!conta) return reply.code(401).send({ erro: 'Não autenticado' });
  // Excluir o último admin trancaria o painel; tirar a flag primeiro é direto no banco
  if (conta.admin) return reply.code(403).send({ erro: 'Contas de administrador não podem ser excluídas pelo portal' });
  if (excedeuExclusaoPorConta(conta.id)) return reply.code(429).send({ erro: 'Muitas tentativas. Espere 15 minutos.' });
  const { senha, confirmacao } = req.body || {};
  if (conta.tem_senha) {
    if (typeof senha !== 'string' || senha.length > SENHA_MAX) return reply.code(400).send({ erro: 'Informe sua senha' });
    const { rows } = await db.query('SELECT senha_hash FROM streamers WHERE id = $1', [conta.id]);
    if (!(await contas.senhaConfere(senha, rows[0]?.senha_hash))) return reply.code(403).send({ erro: 'Senha incorreta' });
  } else if (typeof confirmacao !== 'string' || confirmacao.trim() !== conta.nome_canal) {
    return reply.code(400).send({ erro: 'Digite o nome do canal exatamente como aparece na conta' });
  }

  // Tira a sessão de telemetria da memória ANTES de derrubar a sala: encerrarSessao apaga do Map na hora, então o
  // disconnect dos sockets não faz um segundo flush, e este termina antes do DELETE (sem gravar com o id apagado)
  const flush = encerrarSessao(conta.id);
  derrubarSala(conta.id, 'Esta conta foi excluída.');
  await flush;

  const email = cofre.decifrar(conta.email_cifrado);
  const cliente = await db.connect();
  try {
    await cliente.query('BEGIN');
    await cliente.query('UPDATE sessoes_uso SET streamer_id = NULL WHERE streamer_id = $1', [conta.id]);
    await cliente.query('UPDATE logs_calibragem SET streamer_id = NULL WHERE streamer_id = $1', [conta.id]);
    await cliente.query('DELETE FROM streamers WHERE id = $1', [conta.id]);
    await cliente.query('COMMIT');
  } catch (err) {
    await cliente.query('ROLLBACK');
    throw err;
  } finally {
    cliente.release();
  }
  if (email) {
    enviarEmail(email, 'Sua conta no TCG Scan foi excluída', {
      titulo: 'Conta excluída',
      paragrafos: ['Sua conta no TCG Scan foi excluída a seu pedido, junto com seu e-mail, senha e links do Painel e do OBS.'],
      nota: 'Se não foi você, escreva para contato@tcg-scan.com.',
    });
  }
  reply.header('set-cookie', `${COOKIE_SESSAO}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0`);
  return { ok: true };
});

// Desconectar a Twitch (doc §9.14). Conta com senha: confirma com a senha e pronto.
// Conta sem senha com outro provedor ligado (Twitch + Kick): só confirma, ainda entra pelo outro.
// Conta sem senha e só este provedor: precisa virar conta de e-mail e senha antes, senão fica sem como entrar.
//   - e-mail = o da Twitch (já verificado por ela): aplica na hora;
//   - e-mail novo: guarda o pedido e manda um código de 6 dígitos para ele; aplica em /desvincular/confirmar.
// A sessão atual continua (não precisa entrar de novo). Avatar sai junto (vinha da Twitch).
const VALIDADE_CODIGO_DESVINCULO_MIN = 15;
const TENTATIVAS_CODIGO_DESVINCULO = 5;
const excedeuDesvinculoPorConta = contas.criarLimitador(5, 15 * 60_000);
const hashCodigoDesvinculo = (streamerId, codigo) => contas.sha256(`${streamerId}:${codigo}`);

// Numa transação: e-mail/senha na conta (se vierem) e o vínculo apagado. 23505 = e-mail já é de outra conta.
// exigirOutra: só apaga se outro provedor continuar ligado (trava a conta: dois desvínculos ao mesmo tempo
// não deixam a conta sem senha e sem provedor). false = não havia outro, nada mudou.
async function aplicarDesvinculo(streamerId, provedor, dados, exigirOutra = false) {
  const cliente = await db.connect();
  try {
    await cliente.query('BEGIN');
    if (exigirOutra) {
      await cliente.query('SELECT 1 FROM streamers WHERE id = $1 FOR UPDATE', [streamerId]);
      const { rows } = await cliente.query(
        'SELECT 1 FROM contas_externas WHERE streamer_id = $1 AND provedor <> $2 LIMIT 1', [streamerId, provedor]);
      if (!rows.length) {
        await cliente.query('ROLLBACK');
        return false;
      }
    }
    if (dados) {
      await cliente.query(
        `UPDATE streamers SET email_cifrado = $1, email_indice = $2, email_verificado = TRUE, senha_hash = $3 WHERE id = $4`,
        [dados.email_cifrado, dados.email_indice, dados.senha_hash, streamerId]);
    }
    await cliente.query('UPDATE streamers SET avatar_url = NULL WHERE id = $1', [streamerId]);
    await cliente.query('DELETE FROM contas_externas WHERE streamer_id = $1 AND provedor = $2', [streamerId, provedor]);
    await cliente.query('DELETE FROM desvinculos_pendentes WHERE streamer_id = $1', [streamerId]);
    await cliente.query('COMMIT');
    return true;
  } catch (err) {
    await cliente.query('ROLLBACK');
    throw err;
  } finally {
    cliente.release();
  }
}

const ERRO_EMAIL_EM_USO = 'Este e-mail já é usado por outra conta. Escolha outro.';
function avisarDesvinculo(email, { nome, artigo }) {
  enviarEmail(email, `${nome} desconectad${artigo} da sua conta no TCG Scan`, {
    titulo: `${nome} desconectad${artigo}`,
    paragrafos: [`${artigo.toUpperCase()} ${nome} foi desconectad${artigo} da sua conta. Daqui em diante, entre com este e-mail e a sua senha.`],
    botao: { texto: 'Abrir minha conta', url: `${URL_PUBLICA}/conta` },
    nota: 'Se não foi você, redefina a senha em "Esqueci minha senha" e escreva para contato@tcg-scan.com.',
  });
}

fastify.post('/api/conta/desvincular', async (req, reply) => {
  const conta = await contaDaSessao(req.headers.cookie);
  if (!conta) return reply.code(401).send({ erro: 'Não autenticado' });
  const { provedor: nome, senha, senha_nova: senhaNova, email: emailBruto } = req.body || {};
  const provedor = Object.hasOwn(PROVEDORES, nome) ? PROVEDORES[nome] : null;
  const { rows: [ligada] } = await db.query(
    'SELECT email_cifrado FROM contas_externas WHERE streamer_id = $1 AND provedor = $2', [conta.id, nome]);
  if (!provedor || !ligada) return reply.code(404).send({ erro: 'Esta conta não está conectada' });
  if (excedeuDesvinculoPorConta(conta.id)) return reply.code(429).send({ erro: 'Muitas tentativas. Espere 15 minutos.' });

  if (conta.tem_senha) {
    if (typeof senha !== 'string' || senha.length > SENHA_MAX) return reply.code(400).send({ erro: 'Informe sua senha' });
    const { rows } = await db.query('SELECT senha_hash FROM streamers WHERE id = $1', [conta.id]);
    if (!(await contas.senhaConfere(senha, rows[0]?.senha_hash))) return reply.code(403).send({ erro: 'Senha incorreta' });
    await aplicarDesvinculo(conta.id, nome, null);
    const email = cofre.decifrar(conta.email_cifrado);
    if (email) avisarDesvinculo(email, provedor);
    return { ok: true };
  }

  // Sem senha, mas outro provedor continua ligado: ainda dá para entrar por ele, então não pede e-mail nem senha
  if (await aplicarDesvinculo(conta.id, nome, null, true)) return { ok: true };

  if (typeof senhaNova !== 'string' || senhaNova.length < SENHA_MIN || senhaNova.length > SENHA_MAX) {
    return reply.code(400).send({ erro: `A senha precisa ter de ${SENHA_MIN} a ${SENHA_MAX} caracteres` });
  }
  const emailProvedor = cofre.decifrar(ligada.email_cifrado);
  const email = emailBruto == null || emailBruto === '' ? emailProvedor : normalizarEmail(emailBruto);
  if (!email) return reply.code(400).send({ erro: `${provedor.artigo.toUpperCase()} ${provedor.nome} não informou um e-mail. Informe um e-mail.` });
  if (email.length > 255 || !REGEX_EMAIL.test(email)) return reply.code(400).send({ erro: 'E-mail inválido' });
  const indice = cofre.indice(email);
  // Conta logada pedindo: dizer que o e-mail está em uso não ajuda quem quer descobrir contas (limite acima)
  const { rows: emUso } = await db.query('SELECT 1 FROM streamers WHERE email_indice = $1 AND id <> $2', [indice, conta.id]);
  if (emUso.length) return reply.code(409).send({ erro: ERRO_EMAIL_EM_USO });
  const dados = { email_cifrado: cofre.cifrar(email), email_indice: indice, senha_hash: await contas.hashSenha(senhaNova) };

  if (email === emailProvedor && provedor.emailVerificado) { // e-mail já verificado pelo provedor (Twitch): sem código
    try {
      await aplicarDesvinculo(conta.id, nome, dados);
    } catch (err) {
      if (err.code === '23505') return reply.code(409).send({ erro: ERRO_EMAIL_EM_USO });
      throw err;
    }
    avisarDesvinculo(email, provedor);
    return { ok: true };
  }

  const codigo = String(crypto.randomInt(1_000_000)).padStart(6, '0');
  await db.query(
    `INSERT INTO desvinculos_pendentes (streamer_id, provedor, email_cifrado, email_indice, senha_hash, codigo_hash, expira_em)
     VALUES ($1, $2, $3, $4, $5, $6, CURRENT_TIMESTAMP + make_interval(mins => $7))
     ON CONFLICT (streamer_id) DO UPDATE SET provedor = EXCLUDED.provedor, email_cifrado = EXCLUDED.email_cifrado,
       email_indice = EXCLUDED.email_indice, senha_hash = EXCLUDED.senha_hash, codigo_hash = EXCLUDED.codigo_hash,
       tentativas = 0, expira_em = EXCLUDED.expira_em`,
    [conta.id, nome, dados.email_cifrado, indice, dados.senha_hash, hashCodigoDesvinculo(conta.id, codigo),
      VALIDADE_CODIGO_DESVINCULO_MIN]);
  enviarEmail(email, `Seu código no TCG Scan: ${codigo}`, {
    titulo: 'Confirme seu novo e-mail',
    paragrafos: [
      `Para desconectar ${provedor.artigo} ${provedor.nome} e passar a entrar com este e-mail e senha, digite este código na página da sua conta:`,
      codigo,
      `O código vale por ${VALIDADE_CODIGO_DESVINCULO_MIN} minutos.`,
    ],
    nota: 'Se você não pediu, ignore este e-mail: nada muda na conta.',
  });
  return reply.code(202).send({ pendente: true, email });
});

fastify.post('/api/conta/desvincular/confirmar', async (req, reply) => {
  const conta = await contaDaSessao(req.headers.cookie);
  if (!conta) return reply.code(401).send({ erro: 'Não autenticado' });
  const codigo = typeof req.body?.codigo === 'string' ? req.body.codigo.replace(/\D/g, '') : '';
  // Conta a tentativa antes de comparar: dois pedidos ao mesmo tempo não passam do limite
  const { rows: [pedido] } = await db.query(
    `UPDATE desvinculos_pendentes SET tentativas = tentativas + 1
     WHERE streamer_id = $1 AND expira_em > CURRENT_TIMESTAMP AND tentativas < $2
     RETURNING provedor, email_cifrado, email_indice, senha_hash, codigo_hash`, [conta.id, TENTATIVAS_CODIGO_DESVINCULO]);
  if (!pedido) {
    await db.query('DELETE FROM desvinculos_pendentes WHERE streamer_id = $1', [conta.id]);
    return reply.code(410).send({ erro: 'Código expirado ou com tentativas demais. Peça para desconectar de novo.' });
  }
  const certo = codigo.length === 6 && crypto.timingSafeEqual(
    Buffer.from(hashCodigoDesvinculo(conta.id, codigo)), Buffer.from(pedido.codigo_hash));
  if (!certo) return reply.code(400).send({ erro: 'Código incorreto' });
  if (conta.tem_senha) { // ganhou senha por outro caminho no meio: o pedido não vale mais
    await db.query('DELETE FROM desvinculos_pendentes WHERE streamer_id = $1', [conta.id]);
    return reply.code(409).send({ erro: 'A conta mudou desde o pedido. Tente de novo.' });
  }
  try {
    await aplicarDesvinculo(conta.id, pedido.provedor, pedido);
  } catch (err) {
    if (err.code === '23505') return reply.code(409).send({ erro: ERRO_EMAIL_EM_USO });
    throw err;
  }
  avisarDesvinculo(cofre.decifrar(pedido.email_cifrado), PROVEDORES[pedido.provedor] || { nome: pedido.provedor, artigo: 'a' });
  return { ok: true };
});

// Resumo da página de conta: cartas mostradas no overlay (câmera + busca manual) e as de maior/menor preço atual.
// ponytail: varre logs_calibragem do streamer a cada /api/conta; índice em streamer_id se a tabela crescer.
async function estatisticasDoStreamer(id) {
  const extremo = (ordem) => db.query(
    `SELECT c.nome, c.numero, c.raridade, replace(c.url_imagem, '/high.png', '/low.webp') AS url_imagem, co.nome AS colecao, p.preco_medio::float AS preco_medio
     FROM (SELECT DISTINCT carta_id FROM logs_calibragem WHERE streamer_id = $1) l
     JOIN cartas c ON c.id = l.carta_id
     JOIN precos_snapshot p ON p.carta_id = c.id
     LEFT JOIN colecoes co ON co.id = c.colecao_id
     ORDER BY p.preco_medio ${ordem} LIMIT 1`, [id]);
  const [total, maior, menor] = await Promise.all([
    db.query('SELECT count(*)::int AS n FROM logs_calibragem WHERE streamer_id = $1', [id]),
    extremo('DESC'), extremo('ASC'),
  ]);
  return { total_cartas: total.rows[0].n, maior_carta: maior.rows[0] ?? null, menor_carta: menor.rows[0] ?? null };
}

// Troca do nome do canal (só conta com e-mail e senha; na da Twitch o nome vem de lá). O id não muda: os links continuam.
fastify.patch('/api/conta', async (req, reply) => {
  const conta = await contaDaSessao(req.headers.cookie);
  if (!conta) return reply.code(401).send({ erro: 'Não autenticado' });
  if (!conta.tem_senha) return reply.code(403).send({ erro: 'O nome desta conta vem do provedor (Twitch, Kick ou YouTube): troque por lá' });
  const nomeCanal = typeof req.body?.nome_canal === 'string' ? req.body.nome_canal.trim() : '';
  if (!nomeCanal || nomeCanal.length > 100) return reply.code(400).send({ erro: 'Nome do canal obrigatório (até 100 caracteres)' });
  if (nomeCanal === conta.nome_canal) return reply.code(400).send({ erro: 'Este já é o nome do canal' });
  // Condição no próprio UPDATE: dois pedidos ao mesmo tempo não trocam duas vezes
  const { rows } = await db.query(
    `UPDATE streamers SET nome_canal = $1, nome_canal_alterado_em = CURRENT_TIMESTAMP
     WHERE id = $2 AND (nome_canal_alterado_em IS NULL
                        OR nome_canal_alterado_em <= CURRENT_TIMESTAMP - make_interval(days => ${DIAS_TROCA_NOME}))
     RETURNING nome_canal`, [nomeCanal, conta.id]);
  if (!rows.length) return reply.code(429).send({ erro: `O nome do canal só pode ser trocado 1 vez a cada ${DIAS_TROCA_NOME} dias` });
  return { nome_canal: rows[0].nome_canal, nome_canal_liberado_em: new Date(Date.now() + DIAS_TROCA_NOME * 86400_000).toISOString() };
});

// Link vazou: chave nova invalida os links antigos e derruba painel/OBS abertos com eles
fastify.post('/api/conta/nova-chave', async (req, reply) => {
  const conta = await contaDaSessao(req.headers.cookie);
  if (!conta) return reply.code(401).send({ erro: 'Não autenticado' });
  if (statusConta(conta) !== 'ativo') return reply.code(403).send({ erro: 'Conta sem acesso liberado' });
  if (termosPendentes(conta)) return reply.code(403).send({ erro: 'Aceite a Política de Privacidade atualizada primeiro' });
  const { chave, hash, cifrada } = novaChave();
  await db.query('UPDATE streamers SET chave_hash = $1, chave_cifrada = $2 WHERE id = $3', [hash, cifrada, conta.id]);
  derrubarSala(conta.id, 'Chave de acesso trocada. Use o link novo.');
  return { links: linksDoStreamer(URL_PUBLICA, conta.nome_canal, chave) };
});

function derrubarSala(roomId, motivo) {
  // O disconnect de cada socket faz o flush da sessão de telemetria
  io.to(roomId).emit('acesso-negado', { motivo });
  io.in(roomId).disconnectSockets(true);
}

// :id que não é UUID chega ao Postgres como 22P02 (invalid_text_representation): é "não existe", não erro do servidor
fastify.setErrorHandler((err, req, reply) => {
  if (err.code === '22P02') return reply.code(404).send({ erro: 'Não encontrado' });
  if (!err.statusCode || err.statusCode >= 500) console.error(err);
  reply.code(err.statusCode || 500).send({ erro: err.statusCode && err.statusCode < 500 ? err.message : 'Erro interno' });
});

// Entrada malformada vira 400 antes das rotas (antes era 500): nenhuma rota recebe objeto/lista no corpo
// ({"email": {...}} quebrava String()/regex), e byte nulo o Postgres recusa (22021). Vale para corpo, query e :params.
fastify.addHook('preValidation', async (req, reply) => {
  const valores = [req.body, req.query, req.params].flatMap((o) => (o && typeof o === 'object' ? Object.values(o) : []));
  if (valores.some((v) => (v !== null && typeof v === 'object') || (typeof v === 'string' && v.includes('\0')))) {
    return reply.code(400).send({ erro: 'Requisição inválida' });
  }
});

// --- Admin (sessão do portal de uma conta com a flag admin; mutações protegidas pelo cookie SameSite=Lax) ---
fastify.addHook('onRequest', async (req, reply) => {
  if (!req.url.startsWith('/api/admin')) return;
  const conta = await contaDaSessao(req.headers.cookie);
  if (!conta) return reply.code(401).send({ erro: 'Não autenticado' });
  if (!eAdmin(conta)) return reply.code(403).send({ erro: 'Conta sem permissão de administrador' });
  req.admin = conta;
});

fastify.get('/api/admin/streamers', async (req) => {
  const { rows } = await db.query(
    `SELECT id, nome_canal, chave_cifrada, ativo, aprovado_em, criado_em, email_cifrado, email_verificado, avatar_url,
            termos_aceitos_em, admin,
            CASE WHEN senha_hash IS NOT NULL THEN 'email'
                 ELSE COALESCE((SELECT min(provedor) FROM contas_externas ce WHERE ce.streamer_id = streamers.id), 'admin')
            END AS origem
     FROM streamers ORDER BY criado_em DESC`);
  return rows.map(({ chave_cifrada: chave, email_cifrado: email, ...s }) => ({
    ...s, email: cofre.decifrar(email), status: statusConta(s),
    links: linksDoStreamer(URL_PUBLICA, s.nome_canal, cofre.decifrar(chave)),
  }));
});

// Painel e overlay: o token identifica o streamer; `streamer` = nome do canal, só para quem lê o link
// (o servidor ignora, então renomear o canal não invalida links já colados no OBS)
function linksDoStreamer(base, nomeCanal, chave) {
  const qs = `streamer=${encodeURIComponent(nomeCanal)}&token=${chave}`;
  return { painel: `${base}/painel?${qs}`, overlay: `${base}/overlay?${qs}` };
}

fastify.post('/api/admin/streamers', async (req, reply) => {
  const nomeCanal = typeof req.body?.nome_canal === 'string' ? req.body.nome_canal.trim() : '';
  if (!nomeCanal || nomeCanal.length > 100) return reply.code(400).send({ erro: 'nome_canal obrigatório (até 100 caracteres)' });
  const { hash, cifrada } = novaChave();
  const { rows } = await db.query(
    `INSERT INTO streamers (nome_canal, chave_hash, chave_cifrada, ativo, aprovado_em)
     VALUES ($1, $2, $3, TRUE, CURRENT_TIMESTAMP) RETURNING id, nome_canal, ativo`,
    [nomeCanal, hash, cifrada]);
  return reply.code(201).send(rows[0]);
});

fastify.patch('/api/admin/streamers/:id', async (req, reply) => {
  const { ativo } = req.body || {};
  if (typeof ativo !== 'boolean') return reply.code(400).send({ erro: 'ativo deve ser true ou false' });
  // Admin não se desativa pelo painel (trancaria o último admin para fora); tirar a flag é direto no banco
  if (!ativo) {
    const { rows: alvo } = await db.query('SELECT admin FROM streamers WHERE id = $1', [req.params.id]);
    if (alvo[0]?.admin) return reply.code(403).send({ erro: 'Contas de administrador não podem ser desativadas pelo painel' });
  }
  // Ativar uma conta pendente também a aprova
  const { rows } = await db.query(
    `UPDATE streamers SET ativo = $1, aprovado_em = CASE WHEN $1 THEN COALESCE(aprovado_em, CURRENT_TIMESTAMP) ELSE aprovado_em END
     WHERE id = $2 RETURNING id, ativo`, [ativo, req.params.id]);
  if (!rows[0]) return reply.code(404).send({ erro: 'Streamer não encontrado' });
  if (!ativo) {
    // Desativar derruba painel, OBS e as sessões de login do portal (doc §9.4)
    await db.query('DELETE FROM sessoes_login WHERE streamer_id = $1', [req.params.id]);
    derrubarSala(req.params.id, 'Acesso desativado pelo administrador');
  }
  return rows[0];
});

fastify.post('/api/admin/streamers/:id/aprovar', async (req, reply) => {
  const { rows } = await db.query(
    'UPDATE streamers SET ativo = TRUE, aprovado_em = COALESCE(aprovado_em, CURRENT_TIMESTAMP) WHERE id = $1 RETURNING id, ativo',
    [req.params.id]);
  if (!rows[0]) return reply.code(404).send({ erro: 'Streamer não encontrado' });
  return rows[0];
});

// Recusar = apagar o cadastro pendente (nunca teve acesso, então não tem sessões de uso nem logs)
fastify.delete('/api/admin/streamers/:id', async (req, reply) => {
  const { rowCount } = await db.query('DELETE FROM streamers WHERE id = $1 AND aprovado_em IS NULL', [req.params.id]);
  if (!rowCount) return reply.code(404).send({ erro: 'Cadastro pendente não encontrado' });
  return { ok: true };
});

// Consolidado para a decisão comercial (doc §4)
fastify.get('/api/admin/telemetria', async () => {
  const { rows } = await db.query(`
    SELECT st.id AS streamer_id, st.nome_canal,
           COUNT(su.id)::int                                  AS sessoes,
           COALESCE(SUM(su.tempo_acao_segundos), 0)::int      AS tempo_acao_segundos,
           COALESCE(SUM(su.tempo_standby_segundos), 0)::int   AS tempo_standby_segundos,
           COALESCE(ROUND(AVG(EXTRACT(EPOCH FROM (COALESCE(su.fim_em, CURRENT_TIMESTAMP) - su.inicio_em)))), 0)::int
                                                              AS duracao_media_segundos,
           COALESCE(SUM(su.total_frames_processados), 0)::int AS frames,
           COALESCE(SUM(su.total_cartas_detectadas), 0)::int  AS cartas_camera,
           COALESCE(SUM(su.total_buscas_manuais), 0)::int     AS buscas_manuais,
           (SELECT ROUND(AVG(score_matches), 1)::float FROM logs_calibragem l
             WHERE l.streamer_id = st.id AND l.origem = 'camera_auto') AS score_medio
    FROM streamers st
    LEFT JOIN sessoes_uso su ON su.streamer_id = st.id
    GROUP BY st.id, st.nome_canal
    ORDER BY st.nome_canal`);

  const comTaxas = (r) => {
    const tempoTotal = r.tempo_acao_segundos + r.tempo_standby_segundos;
    const leituras = r.cartas_camera + r.buscas_manuais;
    return {
      ...r,
      pct_acao: tempoTotal ? +(100 * r.tempo_acao_segundos / tempoTotal).toFixed(1) : null,
      taxa_contingencia_manual: leituras ? +(100 * r.buscas_manuais / leituras).toFixed(1) : null,
    };
  };
  // Sessões de contas excluídas (streamer_id NULL, anonimizadas) não aparecem por streamer, mas contam nos totais
  const { rows: [excluidas] } = await db.query(`
    SELECT COUNT(*)::int AS sessoes,
           COALESCE(SUM(tempo_acao_segundos), 0)::int AS tempo_acao_segundos,
           COALESCE(SUM(tempo_standby_segundos), 0)::int AS tempo_standby_segundos,
           COALESCE(SUM(total_frames_processados), 0)::int AS frames,
           COALESCE(SUM(total_cartas_detectadas), 0)::int AS cartas_camera,
           COALESCE(SUM(total_buscas_manuais), 0)::int AS buscas_manuais
    FROM sessoes_uso WHERE streamer_id IS NULL`);
  const soma = (campo) => rows.reduce((t, r) => t + r[campo], excluidas[campo]);
  const totais = comTaxas({
    sessoes: soma('sessoes'), tempo_acao_segundos: soma('tempo_acao_segundos'),
    tempo_standby_segundos: soma('tempo_standby_segundos'), frames: soma('frames'),
    cartas_camera: soma('cartas_camera'), buscas_manuais: soma('buscas_manuais'),
  });
  return { totais, por_streamer: rows.map(comTaxas) };
});

// Arquivos do frontend (lista fechada, sem path traversal)
const HTML = 'text/html; charset=utf-8';
const ARQUIVOS_FRONTEND = {
  'index.html': HTML, 'conta.html': HTML, 'redefinir-senha.html': HTML, 'privacidade.html': HTML, 'painel.html': HTML, 'overlay.html': HTML, 'admin.html': HTML,
  'estilo.css': 'text/css; charset=utf-8', 'comum.js': 'text/javascript; charset=utf-8',
  'lucide.min.js': 'text/javascript; charset=utf-8', // lucide 1.60.0 (dist/umd), servido localmente
  'anime.min.js': 'text/javascript; charset=utf-8', // anime.js 5.1.0 (MIT, dist/bundles/anime.umd.min.js), servido localmente
  // Marca: versões leves geradas dos originais do Nano Banana (os .jfif de 1–2 MB não são servidos)
  'icons/simbolo.png': 'image/png', 'icons/favicon-32.png': 'image/png', 'icons/apple-touch-icon.png': 'image/png',
  'icons/logo-mono.png': 'image/png', 'icons/logo-mono-white.png': 'image/png',
  'fontes.css': 'text/css; charset=utf-8', // Space Grotesk, Onest e JetBrains Mono servidas aqui, sem Google Fonts
  'fontes/space-grotesk.woff2': 'font/woff2', 'fontes/onest.woff2': 'font/woff2', 'fontes/jetbrains-mono.woff2': 'font/woff2',
};
fastify.get('/', (req, reply) => reply.type(HTML).send(fs.createReadStream(path.join(PASTA_FRONTEND, 'index.html'))));
function servirArquivo(arquivo, reply) {
  if (!Object.hasOwn(ARQUIVOS_FRONTEND, arquivo)) return reply.code(404).send(); // lista fechada: sem path traversal
  reply.type(ARQUIVOS_FRONTEND[arquivo]).send(fs.createReadStream(path.join(PASTA_FRONTEND, arquivo)));
}
// Páginas sem .html na URL (/conta, /painel...). O endereço antigo com .html leva um 301 para o limpo, com a query
// junto: links de painel/OBS já copiados continuam valendo e os buscadores trocam o endereço indexado.
const PAGINAS = new Set(Object.keys(ARQUIVOS_FRONTEND).filter((a) => a.endsWith('.html')).map((a) => a.slice(0, -5)));
const PAGINAS_PRIVADAS = new Set(['conta', 'redefinir-senha', 'painel', 'overlay', 'admin']); // fora dos buscadores
fastify.get('/:arquivo', (req, reply) => {
  const arquivo = req.params.arquivo;
  const pagina = arquivo.endsWith('.html') ? arquivo.slice(0, -5) : null;
  if (pagina && PAGINAS.has(pagina)) {
    const query = req.url.includes('?') ? req.url.slice(req.url.indexOf('?')) : '';
    return reply.redirect(`/${pagina === 'index' ? '' : pagina}${query}`, 301);
  }
  if (arquivo === 'index' || !PAGINAS.has(arquivo)) return servirArquivo(arquivo, reply);
  if (PAGINAS_PRIVADAS.has(arquivo)) reply.header('X-Robots-Tag', 'noindex');
  servirArquivo(`${arquivo}.html`, reply);
});
fastify.get('/icons/:arquivo', (req, reply) => servirArquivo(`icons/${req.params.arquivo}`, reply));
fastify.get('/fontes/:arquivo', (req, reply) => servirArquivo(`fontes/${req.params.arquivo}`, reply));

// Migrações idempotentes (o schema.sql só roda na primeira subida do volume). Banco fora do ar não impede o
// reconhecimento de subir, mas o portal e o admin dão erro até o próximo boot com o banco no ar.
async function migrar() {
  const pasta = path.join(__dirname, '..', 'database', 'migracoes');
  for (const arquivo of fs.readdirSync(pasta).filter((a) => a.endsWith('.sql')).sort()) {
    await db.query(fs.readFileSync(path.join(pasta, arquivo), 'utf8'));
  }
}

// Dados antigos em texto claro (e-mail da 001, chave_acesso do schema.sql): cifra/gera hash e apaga as colunas.
// Numa transação: ou converte tudo, ou nada muda.
async function migrarDadosCifrados() {
  const cliente = await db.connect();
  try {
    await cliente.query('BEGIN');
    const { rows: colunas } = await cliente.query(
      `SELECT column_name FROM information_schema.columns
       WHERE table_name = 'streamers' AND column_name IN ('email', 'chave_acesso')`);
    const tem = new Set(colunas.map((c) => c.column_name));
    if (tem.has('email')) {
      const { rows } = await cliente.query('SELECT id, email FROM streamers WHERE email IS NOT NULL');
      for (const r of rows) {
        const email = normalizarEmail(r.email);
        await cliente.query('UPDATE streamers SET email_cifrado = $1, email_indice = $2 WHERE id = $3',
          [cofre.cifrar(email), cofre.indice(email), r.id]);
      }
      await cliente.query('ALTER TABLE streamers DROP COLUMN email');
      console.log(`Migração: ${rows.length} e-mail(s) cifrado(s), coluna email removida`);
    }
    if (tem.has('chave_acesso')) {
      const { rows } = await cliente.query('SELECT id, chave_acesso FROM streamers');
      for (const r of rows) {
        await cliente.query('UPDATE streamers SET chave_hash = $1, chave_cifrada = $2 WHERE id = $3',
          [contas.sha256(r.chave_acesso), cofre.cifrar(r.chave_acesso), r.id]);
      }
      await cliente.query('ALTER TABLE streamers DROP COLUMN chave_acesso');
      await cliente.query('ALTER TABLE streamers ALTER COLUMN chave_hash SET NOT NULL, ALTER COLUMN chave_cifrada SET NOT NULL');
      console.log(`Migração: ${rows.length} chave(s) de acesso viraram hash + cópia cifrada, coluna chave_acesso removida`);
    }
    await cliente.query('COMMIT');
  } catch (err) {
    await cliente.query('ROLLBACK');
    throw err;
  } finally {
    cliente.release();
  }
}

// HSTS: o navegador passa a recusar HTTP neste domínio. Só em produção (em localhost travaria os outros apps locais)
if (PRODUCAO) fastify.addHook('onSend', async (req, reply) => { reply.header('strict-transport-security', 'max-age=31536000'); });

// Em todo ambiente: nenhuma página pode ir para iframe de outro site (clickjacking em /conta e /admin: clique
// disfarçado em "Nova chave"/"Desativar"; o OBS abre o overlay direto, não em iframe) e o navegador não adivinha tipo.
fastify.addHook('onSend', async (req, reply) => {
  reply.header('x-frame-options', 'DENY');
  reply.header('content-security-policy', "frame-ancestors 'none'");
  reply.header('x-content-type-options', 'nosniff');
});

// Política nova (VERSAO_TERMOS mudou): avisa por e-mail quem ainda não aceitou, uma vez por versão. Só em produção
// (ou AVISAR_POLITICA=1): o banco de dev é cópia do de produção, com e-mails reais. Contas sem e-mail (só Twitch)
// veem só o pop-up em conta.html. Em série e devagar: o plano da Resend aceita poucos envios por segundo.
const INTERVALO_AVISO_POLITICA_MS = 600;
async function avisarPoliticaNova() {
  if (!PRODUCAO && process.env.AVISAR_POLITICA !== '1') return;
  const { rows } = await db.query(
    `SELECT id, email_cifrado FROM streamers
     WHERE email_cifrado IS NOT NULL AND email_verificado
       AND termos_versao IS DISTINCT FROM $1 AND termos_avisado_versao IS DISTINCT FROM $1`, [VERSAO_TERMOS]);
  let enviados = 0;
  for (const s of rows) {
    const ok = await enviarEmail(cofre.decifrar(s.email_cifrado), 'Novidades no TCG Scan e Política de Privacidade atualizada', {
      titulo: 'Novidades no TCG Scan',
      paragrafos: [
        'Agora dá para entrar com a Kick e com o YouTube, além da Twitch.',
        'Por isso atualizamos a Política de Privacidade. No seu próximo acesso, leia a versão nova e aceite para continuar vendo seus links do Painel e do OBS. O Painel e o OBS já abertos continuam funcionando.',
      ],
      botao: { texto: 'Abrir minha conta', url: `${URL_PUBLICA}/conta` },
      nota: `Política de Privacidade: ${URL_PUBLICA}/privacidade`,
    });
    if (ok) {
      enviados++;
      await db.query('UPDATE streamers SET termos_avisado_versao = $1 WHERE id = $2', [VERSAO_TERMOS, s.id]);
    }
    await new Promise((r) => setTimeout(r, INTERVALO_AVISO_POLITICA_MS));
  }
  if (rows.length) console.log(`Política ${VERSAO_TERMOS}: aviso enviado para ${enviados} de ${rows.length} conta(s)`);
}

migrar().then(migrarDadosCifrados)
  .catch((err) => console.error('Falha nas migrações (portal e admin não vão funcionar):', err.message))
  .then(() => fastify.listen({ port: PORTA, host: process.env.HOST || '0.0.0.0' })).then(async () => {
  const base = URL_PUBLICA;
  console.log(`Gateway ouvindo em ${process.env.HOST || '0.0.0.0'}:${PORTA} · portal: ${base}/`);
  // Produção = banco tcg, dev = tcg_dev (doc §9.11): o nome no log mostra na hora se o .env apontou para o banco errado
  console.log(`Banco: ${new URL(URL_BANCO).pathname.slice(1)}`);
  avisarPoliticaNova().catch((err) => console.error('Aviso da política nova:', err.message)); // em segundo plano
  const { rows: admins } = await db.query('SELECT count(*)::int AS n FROM streamers WHERE admin AND ativo').catch(() => ({ rows: [{}] }));
  console.log(admins[0].n
    ? `Admin: ${base}/admin (login pelo portal)`
    : 'Nenhum admin ainda: cadastre-se no portal e rode `npm run criar-admin -- <email>`');
  // Dev: imprime os links prontos do painel/overlay. Produção não: os links são segredos e o log vai para o journald
  if (PRODUCAO) return;
  const { rows } = await db.query('SELECT id, chave_cifrada FROM streamers WHERE ativo ORDER BY id').catch(() => ({ rows: [] }));
  for (const s of rows) {
    const links = linksDoStreamer(base, s.id, cofre.decifrar(s.chave_cifrada));
    console.log(`[${s.id}] Painel:  ${links.painel}\n[${s.id}] Overlay: ${links.overlay}`);
  }
});
