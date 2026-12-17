// Helpers comuns das páginas (script clássico, sem build: define globais antes do script de cada página).
const $ = (id) => document.getElementById(id);

// anime.js (index e painel): quem pediu menos movimento no sistema vê tudo já no estado final
if (window.anime && matchMedia('(prefers-reduced-motion: reduce)').matches) anime.engine.speed = 1000;

// Cria elementos só com textContent: nome de canal e e-mail vêm de usuário, nunca vão para innerHTML
function el(tag, props = {}, ...filhos) {
  const e = Object.assign(document.createElement(tag), props);
  e.append(...filhos.filter((f) => f != null).map((f) => (f instanceof Node ? f : String(f))));
  return e;
}

// Logos de marca para os botões OAuth: path copiado do Simple Icons (CC0, v16.37.0), sem a lib inteira.
// Twitch: logo sem alteração, na cor oficial #9146FF (brand.twitch.tv). Kick: verde oficial #53FC18. YouTube: vermelho #FF0000.
// Provedor sem logo aqui = botão só com texto.
const LOGOS_PROVEDORES = {
  twitch: { cor: '#9146FF', path: 'M11.571 4.714h1.715v5.143H11.57zm4.715 0H18v5.143h-1.714zM6 0L1.714 4.286v15.428h5.143V24l4.286-4.286h3.428L22.286 12V0zm14.571 11.143l-3.428 3.428h-3.429l-3 3v-3H6.857V1.714h13.714Z' },
  kick: { cor: '#53FC18', path: 'M1.333 0h8v5.333H12V2.667h2.667V0h8v8H20v2.667h-2.667v2.666H20V16h2.667v8h-8v-2.667H12v-2.666H9.333V24h-8Z' },
  youtube: { cor: '#FF0000', path: 'M23.498 6.186a3.016 3.016 0 0 0-2.122-2.136C19.505 3.545 12 3.545 12 3.545s-7.505 0-9.377.505A3.017 3.017 0 0 0 .502 6.186C0 8.07 0 12 0 12s0 3.93.502 5.814a3.016 3.016 0 0 0 2.122 2.136c1.871.505 9.376.505 9.376.505s7.505 0 9.377-.505a3.015 3.015 0 0 0 2.122-2.136C24 15.93 24 12 24 12s0-3.93-.502-5.814zM9.545 15.568V8.432L15.818 12l-6.273 3.568z' },
};
function logoProvedor(id) {
  const logo = LOGOS_PROVEDORES[id];
  if (!logo) return null;
  const ns = 'http://www.w3.org/2000/svg';
  const svg = document.createElementNS(ns, 'svg');
  svg.setAttribute('viewBox', '0 0 24 24');
  svg.setAttribute('width', '16');
  svg.setAttribute('height', '16');
  svg.setAttribute('aria-hidden', 'true');
  const path = document.createElementNS(ns, 'path');
  path.setAttribute('d', logo.path);
  path.setAttribute('fill', logo.cor);
  svg.append(path);
  return svg;
}

// Copia o texto e dá retorno no próprio botão por 1,5 s. Guarda os nós originais (ícone SVG + texto):
// restaurar por textContent perdia o ícone.
const conteudoOriginal = new WeakMap();
async function copiar(botao, texto) {
  // clique duplo não grava "Copiado ✓" como original
  if (!conteudoOriginal.has(botao)) conteudoOriginal.set(botao, [...botao.childNodes]);
  await navigator.clipboard.writeText(texto);
  botao.textContent = 'Copiado ✓';
  botao.classList.add('copiado');
  clearTimeout(botao.timerCopiado);
  botao.timerCopiado = setTimeout(() => {
    botao.replaceChildren(...conteudoOriginal.get(botao));
    conteudoOriginal.delete(botao);
    botao.classList.remove('copiado');
  }, 1500);
}

// <i data-lucide="nome">, convertido em SVG por atualizarIcones()
function iconeLucide(nome) {
  const i = document.createElement('i');
  i.setAttribute('data-lucide', nome);
  return i;
}

// Toast no canto da tela para respostas de ações. tipo 'sucesso' (some em 4 s) | 'erro' (8 s, role=alert).
// A mesma mensagem já visível não empilha (ex.: o polling de 30 s falhando várias vezes).
function toast(texto, tipo = 'sucesso') {
  let pilha = document.getElementById('toasts');
  if (!pilha) {
    pilha = el('div', { id: 'toasts', className: 'toasts' });
    document.body.append(pilha);
  }
  if ([...pilha.children].some((t) => t.dataset.texto === texto && !t.classList.contains('saindo'))) return;
  const fechar = () => {
    if (item.classList.contains('saindo')) return;
    item.classList.add('saindo');
    item.addEventListener('animationend', () => item.remove(), { once: true });
    setTimeout(() => item.remove(), 400); // garantia se o animationend não vier
  };
  const botao = el('button', { type: 'button', className: 'toast-fechar', onclick: fechar }, iconeLucide('x'));
  botao.setAttribute('aria-label', 'Fechar aviso');
  const item = el('div', { className: `toast ${tipo}` },
    iconeLucide(tipo === 'erro' ? 'circle-alert' : 'circle-check'), el('span', {}, texto), botao);
  item.dataset.texto = texto;
  item.setAttribute('role', tipo === 'erro' ? 'alert' : 'status');
  pilha.append(item);
  atualizarIcones();
  setTimeout(fechar, tipo === 'erro' ? 8000 : 4000);
}

// Modal de confirmação no lugar do confirm() do navegador. Resolve true só em "Confirmar" (Esc/Cancelar = false);
// o foco começa em Cancelar, então um Enter apressado não confirma. Tudo entra como texto/Node (nome de canal é input).
// aoConfirmar(modal): opcional, roda com o modal aberto; false = continua aberto (ex.: erro, ou voltou do cartão empilhado)
function confirmar({ titulo, icone = 'circle-help', conteudo, aviso, botao = 'Confirmar', cancelar = 'Cancelar', perigo = false, aoConfirmar }) {
  const modal = el('dialog', { className: 'modal' },
    el('form', { method: 'dialog' },
      el('h3', {}, iconeLucide(icone), titulo),
      typeof conteudo === 'string' ? el('p', { className: 'modal-texto' }, conteudo) : conteudo,
      aviso ? el('p', { className: 'aviso' }, iconeLucide('triangle-alert'), aviso) : null,
      el('div', { className: 'acoes' },
        el('button', { value: 'cancelar', formNoValidate: true }, cancelar), // cancela com campo obrigatório vazio
        el('button', { value: 'confirmar', className: perigo ? 'perigo' : 'primario' }, botao))));
  modal.setAttribute('aria-label', titulo);
  document.body.append(modal);
  atualizarIcones();

  // Botões e Esc passam por aqui para a animação de saída rodar antes do close() (o padrão fecharia na hora).
  // setTimeout = garantia se o animationend não vier.
  let fechando = false;
  function fechar(valor) {
    if (fechando) return;
    fechando = true;
    modal.classList.add('saindo');
    const pronto = () => modal.open && modal.close(valor);
    modal.addEventListener('animationend', pronto, { once: true });
    setTimeout(pronto, 300);
  }
  modal.querySelector('form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const valor = e.submitter?.value || '';
    if (valor === 'confirmar' && aoConfirmar) {
      e.submitter.disabled = true;
      const seguir = await aoConfirmar(modal).finally(() => { e.submitter.disabled = false; });
      if (!seguir) return;
    }
    fechar(valor);
  });
  modal.addEventListener('cancel', (e) => {
    e.preventDefault();
    fechar('');
  });

  modal.showModal();
  return new Promise((ok) => modal.addEventListener('close', () => {
    modal.remove();
    ok(modal.returnValue === 'confirmar');
  }, { once: true }));
}

// Ícones Lucide: <i data-lucide="nome"> vira SVG. Cópia local fixa (lucide.min.js, v1.60.0), não CDN:
// script de terceiro sem versão rodaria com a sessão do admin.
function atualizarIcones() {
  if (window.lucide) {
    window.lucide.createIcons();
  }
}

(function carregarLucide() {
  if (window.lucide) return atualizarIcones();
  const script = document.createElement('script');
  script.src = '/lucide.min.js';
  script.onload = atualizarIcones;
  document.head.appendChild(script);
})();

// Acordeão: <details> nativo abre/fecha seco; anima a altura entre fechado e aberto (também no meio de outra animação)
document.addEventListener('click', (e) => {
  const summary = e.target.closest('details > summary');
  if (!summary || matchMedia('(prefers-reduced-motion: reduce)').matches) return;
  e.preventDefault();
  const d = summary.parentElement;
  const fechar = d.open && !d.classList.contains('fechando');
  const de = d.offsetHeight;
  d.getAnimations().forEach((a) => a.cancel());
  d.open = !fechar;
  const ate = d.offsetHeight;
  d.open = true;
  d.classList.toggle('fechando', fechar);
  d.style.overflow = 'hidden';
  d.animate({ height: [`${de}px`, `${ate}px`] }, { duration: 280, easing: 'cubic-bezier(.2, .7, .3, 1)' }).onfinish = () => {
    d.open = !fechar;
    d.classList.remove('fechando');
    d.style.overflow = '';
  };
});
