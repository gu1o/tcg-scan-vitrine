// Promove uma conta do portal a admin (e a aprova/ativa). Uso: npm run criar-admin -- <email>
// A conta precisa existir (cadastro em /) e o servidor precisa ter subido uma vez (migração 003_admin.sql).
const { Pool } = require('pg');
const contas = require('./contas');

(async () => {
  const email = String(process.argv[2] || '').trim().toLowerCase();
  if (!email) throw new Error('Uso: npm run criar-admin -- <email>');
  const cofre = contas.criarCofre(process.env.CHAVE_CRIPTOGRAFIA);
  const db = new Pool({ connectionString: process.env.DATABASE_URL || 'postgresql://tcg:tcg@localhost:5432/tcg' });
  try {
    const { rows } = await db.query(
      `UPDATE streamers SET admin = TRUE, ativo = TRUE, aprovado_em = COALESCE(aprovado_em, CURRENT_TIMESTAMP)
       WHERE email_indice = $1 RETURNING id`, [cofre.indice(email)]);
    if (!rows[0]) throw new Error(`Nenhuma conta com o e-mail ${email}. Cadastre-se no portal (/) e rode de novo.`);
    console.log(`${rows[0].id} agora é admin. Entre pelo portal e abra /admin.`);
  } finally {
    await db.end();
  }
})().catch((err) => {
  console.error(err.code === '42703' ? 'Coluna admin não existe: suba o servidor uma vez para rodar as migrações.' : err.message);
  process.exit(1);
});
