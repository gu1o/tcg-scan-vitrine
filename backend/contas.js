// Helpers do Portal do Streamer (doc §9): senha, token de sessão, cookie, limite de tentativas,
// PKCE do login (RFC 7636) e cofre de dados pessoais (AES-256-GCM + índice HMAC).
// `node contas.js` roda o selftest (faz parte do npm test).
const crypto = require('crypto');
const { promisify } = require('util');

const scrypt = promisify(crypto.scrypt);
const TAMANHO_HASH = 64;

async function hashSenha(senha) {
  const salt = crypto.randomBytes(16);
  return `${salt.toString('hex')}:${(await scrypt(senha, salt, TAMANHO_HASH)).toString('hex')}`;
}

// Hash usado quando o e-mail não existe: o login leva o mesmo tempo e não revela quais e-mails têm conta
const HASH_FALSO = `${'0'.repeat(32)}:${'0'.repeat(TAMANHO_HASH * 2)}`;

const REGEX_HASH_SENHA = /^[0-9a-f]{32}:[0-9a-f]{128}$/;
async function senhaConfere(senha, armazenado) {
  const valido = REGEX_HASH_SENHA.test(armazenado || ''); // conta sem senha (só OAuth) ou hash corrompido: nunca confere
  const [salt, hash] = (valido ? armazenado : HASH_FALSO).split(':');
  const calculado = await scrypt(senha, Buffer.from(salt, 'hex'), TAMANHO_HASH);
  return crypto.timingSafeEqual(calculado, Buffer.from(hash, 'hex')) && valido;
}

const novoToken = () => crypto.randomBytes(32).toString('base64url');
const sha256 = (texto) => crypto.createHash('sha256').update(texto).digest('hex');

function lerCookie(cabecalho, nome) {
  for (const parte of (cabecalho || '').split(';')) {
    const i = parte.indexOf('=');
    if (i > 0 && parte.slice(0, i).trim() === nome) return decodeURIComponent(parte.slice(i + 1).trim());
  }
  return null;
}

// ponytail: contador em memória, zera no restart e não vale entre várias instâncias; Redis se escalar horizontalmente
function criarLimitador(maximo, janelaMs) {
  const contagens = new Map(); // chave -> { n, zeraEm }
  setInterval(() => {
    const agora = Date.now();
    for (const [chave, c] of contagens) if (c.zeraEm <= agora) contagens.delete(chave);
  }, janelaMs).unref();
  // true = passou do limite (conta esta tentativa)
  const excedeu = (chave) => {
    const agora = Date.now();
    let c = contagens.get(chave);
    if (!c || c.zeraEm <= agora) contagens.set(chave, (c = { n: 0, zeraEm: agora + janelaMs }));
    return ++c.n > maximo;
  };
  // true = já está no limite, sem contar nada (para limitar só as falhas: consulta antes, conta depois de falhar)
  excedeu.consultar = (chave) => {
    const c = contagens.get(chave);
    return !!c && c.zeraEm > Date.now() && c.n >= maximo;
  };
  return excedeu;
}

// PKCE: o navegador manda o desafio no login e o verificador na troca do código pela sessão.
// Quem interceptar só o código não consegue trocá-lo.
const REGEX_VERIFICADOR_PKCE = /^[A-Za-z0-9._~-]{43,128}$/;
const REGEX_DESAFIO_PKCE = /^[A-Za-z0-9_-]{43}$/;
const desafioPkce = (verificador) => crypto.createHash('sha256').update(verificador).digest('base64url');
function pkceConfere(verificador, desafio) {
  if (typeof verificador !== 'string' || !REGEX_VERIFICADOR_PKCE.test(verificador)) return false;
  return crypto.timingSafeEqual(Buffer.from(desafioPkce(verificador)), Buffer.from(desafio));
}

// Cofre de dados pessoais em repouso (LGPD art. 46). Uma chave mestra (CHAVE_CRIPTOGRAFIA, 32 bytes em hex, fora do
// banco) gera via HKDF uma chave de cifra e uma de HMAC. O HMAC é o "índice cego": busca e unicidade sem decifrar.
// Trocar a chave mestra torna os dados ilegíveis: ela precisa de backup junto com o do banco.
function criarCofre(chaveMestraHex) {
  if (!/^[0-9a-f]{64}$/i.test(chaveMestraHex || '')) {
    throw new Error('CHAVE_CRIPTOGRAFIA ausente ou inválida (64 caracteres hex). Gere com: openssl rand -hex 32');
  }
  const mestra = Buffer.from(chaveMestraHex, 'hex');
  const derivar = (uso) => Buffer.from(crypto.hkdfSync('sha256', mestra, Buffer.alloc(0), `buscador-tcg:${uso}`, 32));
  const chaveCifra = derivar('cifra-v1');
  const chaveHmac = derivar('hmac-v1');
  return {
    cifrar(texto) {
      const iv = crypto.randomBytes(12);
      const cifra = crypto.createCipheriv('aes-256-gcm', chaveCifra, iv);
      const dados = Buffer.concat([cifra.update(texto, 'utf8'), cifra.final()]);
      return ['v1', iv, cifra.getAuthTag(), dados].map((p) => (Buffer.isBuffer(p) ? p.toString('base64url') : p)).join(':');
    },
    decifrar(armazenado) {
      if (armazenado == null) return null;
      const [versao, iv, tag, dados] = armazenado.split(':');
      if (versao !== 'v1') throw new Error(`Versão de cifra desconhecida: ${versao}`);
      const decifra = crypto.createDecipheriv('aes-256-gcm', chaveCifra, Buffer.from(iv, 'base64url'));
      decifra.setAuthTag(Buffer.from(tag, 'base64url')); // GCM: dado adulterado no banco falha aqui
      return Buffer.concat([decifra.update(Buffer.from(dados, 'base64url')), decifra.final()]).toString('utf8');
    },
    indice: (texto) => crypto.createHmac('sha256', chaveHmac).update(texto).digest('hex'),
  };
}

module.exports = {
  hashSenha, senhaConfere, novoToken, sha256, lerCookie, criarLimitador,
  REGEX_DESAFIO_PKCE, desafioPkce, pkceConfere, criarCofre,
};

if (require.main === module) {
  const assert = require('assert');
  (async () => {
    const h = await hashSenha('senha-boa-123');
    assert.match(h, /^[0-9a-f]{32}:[0-9a-f]{128}$/);
    assert.notStrictEqual(h, await hashSenha('senha-boa-123'), 'salt por usuário');
    assert(await senhaConfere('senha-boa-123', h));
    assert(!(await senhaConfere('senha-errada', h)));
    assert(!(await senhaConfere('qualquer', null)), 'conta inexistente nunca confere');
    assert(!(await senhaConfere('qualquer', 'x')), 'hash corrompido não derruba o login');

    assert.strictEqual(lerCookie('a=1; sessao=abc%2Fd; b=2', 'sessao'), 'abc/d');
    assert.strictEqual(lerCookie('xsessao=1', 'sessao'), null);
    assert.strictEqual(lerCookie(undefined, 'sessao'), null);

    const passou = criarLimitador(2, 60_000);
    assert.deepStrictEqual([passou('ip'), passou('ip'), passou('ip'), passou('outro')], [false, false, true, false]);
    // consultar() não conta: só as falhas contam (join-room/busca manual com token errado)
    const falhas = criarLimitador(2, 60_000);
    assert.deepStrictEqual([falhas.consultar('ip'), falhas('ip'), falhas.consultar('ip'), falhas('ip')], [false, false, false, false]);
    assert.deepStrictEqual([falhas.consultar('ip'), falhas.consultar('ip'), falhas.consultar('outro')], [true, true, false]);
    // Vetor de teste do RFC 7636, apêndice B
    const verificador = 'dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk';
    assert.strictEqual(desafioPkce(verificador), 'E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM');
    assert(pkceConfere(verificador, 'E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM'));
    assert(!pkceConfere(verificador.replace('d', 'e'), 'E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM'));
    assert(!pkceConfere(undefined, 'E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM'));

    assert.throws(() => criarCofre(undefined), /CHAVE_CRIPTOGRAFIA/);
    const cofre = criarCofre('11'.repeat(32));
    const cifrado = cofre.cifrar('pessoa@exemplo.com');
    assert.notStrictEqual(cifrado, cofre.cifrar('pessoa@exemplo.com'), 'IV aleatório');
    assert.strictEqual(cofre.decifrar(cifrado), 'pessoa@exemplo.com');
    assert.strictEqual(cofre.decifrar(null), null);
    const [v, iv, tag, dados] = cifrado.split(':');
    const adulterado = [v, iv, tag, (dados[0] === 'A' ? 'B' : 'A') + dados.slice(1)].join(':');
    assert.throws(() => cofre.decifrar(adulterado), 'GCM detecta adulteração');
    assert.throws(() => criarCofre('22'.repeat(32)).decifrar(cifrado), 'outra chave não decifra');
    assert.strictEqual(cofre.indice('a@b.co'), cofre.indice('a@b.co'));
    assert.notStrictEqual(cofre.indice('a@b.co'), criarCofre('22'.repeat(32)).indice('a@b.co'));
    console.log('contas.js selftest ok');
  })().catch((err) => { console.error(err); process.exit(1); });
}
