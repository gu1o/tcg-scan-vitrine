"""Atualiza precos_principal e recria precos_snapshot de forma atômica. Rodar via CRON às 03:00.

Uso:  python scraper_precos.py            (MYP_INTERVALO_S=5 MYP_LOTE_MEDIO=3000 MYP_PACOTE=10 MYP_CONTATO=email-ou-url opcionais)
      python scraper_precos.py --colecoes (só mostra qual edição da MYP casou com cada coleção, sem preços)
      python scraper_precos.py --selftest (parser + robots.txt, sem rede e sem banco)

Fonte: MYP Cards (doc §8.1). A lista de edições (/pokemon/edicoes, ~11 páginas) dá o slug de cada coleção,
casado pelo nome. A listagem da coleção (30 cartas por página) dá o menor preço de cada carta (~7 páginas).
As menores ofertas são gravadas em pacotes de MYP_PACOTE coleções (padrão 10): se a rodada cair no meio, o que já
veio fica em precos_principal e entra no snapshot da próxima troca.
O "Preço médio" só está na página de cada carta (1 requisição por carta: o catálogo inteiro levaria ~24 h), então
vai em rodízio: cada noite busca o de MYP_LOTE_MEDIO cartas (padrão 3000, ~4 h), as de médio mais antigo primeiro.
Carta que nunca teve médio buscado fica com preco_medio = menor preço e o overlay diz "Menor oferta".
A MYP não tem máximo: preco_maximo = preco_medio.
"""
import html
import unicodedata
import os
import re
import sys
import time
import urllib.request
from datetime import datetime, timezone

import psycopg

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://tcg:tcg@localhost:5432/tcg")

SITE = "https://mypcards.com"
AGENTE = "BuscadorTCG-precos"
USER_AGENT = AGENTE + "/1.0" + (f" (+{os.environ['MYP_CONTATO']})" if os.environ.get("MYP_CONTATO") else "")
INTERVALO_S = float(os.environ.get("MYP_INTERVALO_S", "5"))  # no servidor, use um intervalo maior
MAX_PAGINAS = 30

# Coleção do catálogo (TCGdex) → slug da coleção na MYP, à mão. Vence a descoberta automática por nome:
# use para coleção que não casou ou casou errado (veja --colecoes)
SLUGS_MYP = {
    "sv03.5": "escarlate-e-violeta-151",
    "cel25c": "celebrations-classic-collection",
    # Nome diferente do TCGdex (conferido na lista de edições em 05/11/2026)
    "xy12": "xy-12-evolutions",
    "sm1": "sol-lua",
    "bw6": "black-white-6-dragons-exalted",
    "sma": "shiny-vault",
    "me02.5": "me-ascended-heroes",
    "30th": "me-30th-celebration",
    "fut2020": "pokemon-futsal-promos-2020",
    "ru1": "rumble",
    # Edição em inglês; sv11b/sv11w/s10b são as japonesas
    "sv10.5b": "sv-black-bolt",
    "sv10.5w": "sv-white-flare",
    "swsh10.5": "pokemon-go",
    # Promos. A MYP tem duas edições para SM/SWSH/SV promos (ex.: sol-lua-promos e sun-moon-promotional): usei a
    # com nome em PT. Promos têm códigos (SM01, SWSH001) que ler_listagem ainda não lê: devem sair com poucos preços
    "bwp": "bw-black-star-promos",
    "dpp": "dp-black-star-promos",
    "hgssp": "hgss-black-star-promos",
    "xyp": "xy-promos",
    "smp": "sol-lua-promos",
    "swshp": "espada-e-escudo-promos",
    "svp": "escarlate-e-violeta-promo",
}
# Quantas páginas de carta (preço médio) por rodada; com o intervalo de 5 s, 3000 ≈ 4 h e o catálogo renova em ~6 dias
LOTE_MEDIO = int(os.environ.get("MYP_LOTE_MEDIO", "3000"))
PACOTE_COLECOES = max(1, int(os.environ.get("MYP_PACOTE", "10")))


def baixar(url):
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.read().decode("utf-8", errors="replace")


def regras_robots(texto, agente=AGENTE):
    """(regras, crawl_delay) do grupo do nosso robô, ou do grupo "*" se não houver um próprio.

    O urllib.robotparser não serve: aplica a primeira regra da lista (o "Allow: /" da MYP libera tudo)
    e não entende * e $. Aqui vale a regra mais longa, como na RFC 9309.
    """
    grupos, atuais, lendo_regras = {}, [], False
    for linha in texto.splitlines():
        campo, _, valor = linha.split("#", 1)[0].partition(":")
        campo, valor = campo.strip().lower(), valor.strip()
        if campo == "user-agent":
            if lendo_regras:  # um User-agent depois de regras abre um grupo novo
                atuais, lendo_regras = [], False
            atuais.append(valor.lower())
            grupos.setdefault(valor.lower(), {"regras": [], "atraso": None})
        elif campo in ("allow", "disallow", "crawl-delay") and atuais:
            lendo_regras = True
            for a in atuais:
                if campo == "crawl-delay":
                    grupos[a]["atraso"] = float(valor)
                elif valor:  # "Disallow:" vazio não bloqueia nada
                    grupos[a]["regras"].append((campo == "allow", valor))
    grupo = grupos.get(agente.lower()) or grupos.get("*") or {"regras": [], "atraso": None}
    return grupo["regras"], grupo["atraso"]


def permitido(regras, caminho):
    melhor = (-1, True)  # sem regra que case = liberado; empate de tamanho = Allow vence
    for permite, padrao in regras:
        rx = re.escape(padrao).replace(r"\*", ".*")
        if rx.endswith(r"\$"):
            rx = rx[:-2] + "$"
        if re.match(rx, caminho):
            melhor = max(melhor, (len(padrao), permite))
    return melhor[1]


def numero_base(numero):
    """'004/102' → '4', 'SWSH001/307' → 'swsh1', 'TG01' → 'tg1': só o número impresso (com o prefixo de letras
    de promos, Trainer Gallery e Shiny Vault), sem total, minúsculo e sem zeros à esquerda."""
    return re.sub(r"^([a-z]*)0*(?=\d)", r"\1", numero.split("/")[0].lower())


def ler_listagem(pagina):
    """{id do anúncio: (número base, nome, menor preço em R$, caminho da página da carta)} de uma página da listagem.

    Variantes (205/165p1 = carta de metal, xy94p1) e anúncios "outros" (selados, graduadas) ficam de fora.
    Número com prefixo de letras entra (sv122/122, tg01/172, swsh307, pr-xy_xy99/211): sem ele a página 1 de
    Destinos Brilhantes/Astros Cintilantes (só SV/TG) voltava vazia e a coleção parava antes das cartas normais.
    """
    cartas = {}
    for item in pagina.split('<li class="stream-item"')[1:]:
        ga = re.search(r'data-ga-item-id="(pokemon_[a-z0-9-]+_([a-z]*\d+)(?:/[a-z-]*\d*)?)"', item)
        nome = re.search(r'<h3 title="([^"]*)"', item)
        preco = re.search(r'card-preco moeda">\s*R\$\s*([\d.,]+)', item)
        link = re.search(r'href="(/pokemon/produto/[^"?]+)"', item)
        if ga and nome and preco and link:
            valor = reais(preco.group(1))
            if valor > 0:  # "Charizard (004/102)" → "Charizard"
                nome_limpo = re.sub(r"\s*\([^)]*\)\s*$", "", html.unescape(nome.group(1))).strip()
                cartas[ga.group(1)] = (numero_base(ga.group(2)), nome_limpo, valor, link.group(1))
    return cartas


def reais(texto):
    """'1.800,00' → 1800.0"""
    return float(texto.replace(".", "").replace(",", "."))


def preco_medio_produto(pagina):
    """"Preço médio" do resumo da página da carta (fica no title do selo de menor preço), ou None."""
    m = re.search(r"Preço médio R\$\s*([\d.,]+)", pagina)
    return reais(m.group(1)) if m else None


def normalizar(nome):
    """'Mega Evolução — Fogo Fantasmagórico' → 'megaevolucaofogofantasmagorico' (sem acento, espaço e pontuação)"""
    sem_acento = unicodedata.normalize("NFKD", html.unescape(nome)).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]", "", sem_acento.lower())


def ler_edicoes(pagina):
    """[(slug, nome, subtítulo)] de uma página de /pokemon/edicoes. Subtítulo = nome em inglês (às vezes vazio)."""
    edicoes = []
    for item in pagina.split('class="edicao-item"')[1:]:
        slug = re.search(r'href="/pokemon/([a-z0-9-]+)"', item)
        nome = re.search(r'class="edicao-nome">([^<]*)<', item)
        sub = re.search(r'class="edicao-subtitulo">([^<]*)<', item)
        if slug and nome:
            edicoes.append((slug.group(1), html.unescape(nome.group(1)).strip(), html.unescape(sub.group(1)).strip() if sub else ""))
    return edicoes


def edicoes_myp(regras, intervalo):
    edicoes = {}
    for pagina in range(1, MAX_PAGINAS + 1):
        caminho = f"/pokemon/edicoes?page={pagina}&per-page=48"
        if not permitido(regras, caminho):
            raise RuntimeError(f"robots.txt bloqueia {caminho}")
        novas = {e[0]: e for e in ler_edicoes(baixar(SITE + caminho)) if e[0] not in edicoes}
        if not novas:  # passou da última página
            break
        edicoes.update(novas)
        time.sleep(intervalo)
    return list(edicoes.values())


def casar_colecoes(colecoes, edicoes):
    """({colecao_id: slug}, {colecao_id: [slugs]} ambíguas). colecoes = [(id, nome)] do catálogo.

    Casa o nome da coleção (PT do TCGdex, ou EN nas antigas) com o nome da edição na MYP, o subtítulo em inglês
    ou o que vem depois do prefixo da série ("Escarlate e Violeta: 151" → "151"). Mais de uma edição com a
    mesma chave (ex.: edição japonesa com o mesmo nome em inglês) → ambígua, fica sem slug até ir para SLUGS_MYP.
    """
    por_chave = {}
    for slug, nome, sub in edicoes:
        chaves = {normalizar(n) for texto in (nome, sub) if texto for n in (texto, re.split(r"[:—–]", texto)[-1])}
        for chave in chaves - {""}:
            por_chave.setdefault(chave, set()).add(slug)
    slugs, ambiguas = {}, {}
    for colecao_id, nome in colecoes:
        achadas = por_chave.get(normalizar(nome), set())
        if len(achadas) == 1:
            slugs[colecao_id] = achadas.pop()
        elif achadas:
            ambiguas[colecao_id] = sorted(achadas)
    return slugs, ambiguas


def precos_da_colecao(slug, regras, intervalo):
    anuncios = {}
    for pagina in range(1, MAX_PAGINAS + 1):
        caminho = f"/pokemon/{slug}?page={pagina}&sort=-codigoproduto"
        if not permitido(regras, caminho):
            raise RuntimeError(f"robots.txt bloqueia {caminho}")
        novos = {k: v for k, v in ler_listagem(baixar(SITE + caminho)).items() if k not in anuncios}
        if not novos:  # passou da última página (a MYP repete a última ou volta vazia)
            break
        anuncios.update(novos)
        time.sleep(intervalo)
    return list(anuncios.values())


def casar(cartas, anuncios):
    """{carta_id: anúncio}. cartas = [(id, numero, nome)] do catálogo; anuncios = [(número base, nome, preço, caminho)].

    Número único na coleção → casa pelo número (vários anúncios com ele, ex. XY98 em dois produtos → o mais barato). Número repetido (na Coleção Clássica há quatro cartas 15,
    de coleções originais diferentes) → casa pelo nome; quem não bater fica sem preço.
    """
    por_numero = {}
    for anuncio in anuncios:
        por_numero.setdefault(anuncio[0], []).append((anuncio[1].lower(), anuncio))
    mesmos = {}
    for carta in cartas:
        mesmos.setdefault(numero_base(carta[1]), []).append(carta)
    precos = {}
    for numero, grupo in mesmos.items():
        ofertas = por_numero.get(numero, [])
        for carta_id, _, nome in grupo:
            achado = min((a for _, a in ofertas), key=lambda a: a[2]) if len(grupo) == 1 and ofertas else next((a for n, a in ofertas if n == nome.lower()), None)
            if achado is not None:
                precos[carta_id] = achado
    return precos


def slugs_das_colecoes(conn, regras, intervalo):
    """{colecao_id: slug}: descoberta por nome na lista de edições + SLUGS_MYP por cima. Avisa o que não casou."""
    colecoes = conn.execute("SELECT id, nome FROM colecoes ORDER BY id").fetchall()
    slugs, ambiguas = casar_colecoes(colecoes, edicoes_myp(regras, intervalo))
    slugs.update(SLUGS_MYP)
    for colecao_id, nome in colecoes:
        if colecao_id not in slugs:
            motivo = f"ambígua: {', '.join(ambiguas[colecao_id])}" if colecao_id in ambiguas else "nenhuma edição com esse nome"
            print(f"{colecao_id} ({nome}): sem edição na MYP ({motivo}); mantém os preços anteriores", file=sys.stderr)
    return slugs


def mostrar_colecoes():
    regras, atraso = regras_robots(baixar(SITE + "/robots.txt"))
    with psycopg.connect(DATABASE_URL) as conn:
        slugs = slugs_das_colecoes(conn, regras, max(INTERVALO_S, atraso or 0))
        nomes = dict(conn.execute("SELECT id, nome FROM colecoes").fetchall())
    for colecao_id, slug in sorted(slugs.items()):
        print(f"{colecao_id:10} {nomes.get(colecao_id, '?'):40} → {slug}")
    print(f"{len(slugs)}/{len(nomes)} coleções com edição na MYP")


def main():
    regras, atraso = regras_robots(baixar(SITE + "/robots.txt"))
    intervalo = max(INTERVALO_S, atraso or 0)

    with psycopg.connect(DATABASE_URL) as conn:
        cartas = conn.execute("SELECT id, colecao_id, numero, nome FROM cartas").fetchall()
        slugs = slugs_das_colecoes(conn, regras, intervalo)
        ofertas = {}  # carta_id: (menor oferta, caminho da página da carta)
        pacote = {}  # ofertas ainda não gravadas
        colecoes = [c for c in sorted({c[1] for c in cartas}) if slugs.get(c)]
        for i, colecao in enumerate(colecoes, 1):
            if pacote and (i - 1) % PACOTE_COLECOES == 0:  # fecha o pacote anterior antes de abrir o próximo
                gravar_ofertas(conn, pacote)
                print(f"pacote gravado: {len(pacote)} cartas ({i - 1}/{len(colecoes)} coleções)")
                pacote = {}
            slug = slugs[colecao]
            try:
                da_myp = precos_da_colecao(slug, regras, intervalo)
            except Exception as e:  # uma coleção com erro não derruba a rodada; mantém o preço de ontem
                print(f"{colecao}: erro na MYP ({e}), mantém os preços anteriores", file=sys.stderr)
                continue
            achadas = casar([(c[0], c[2], c[3]) for c in cartas if c[1] == colecao], da_myp)
            for carta_id, (_, _, minimo, caminho) in achadas.items():
                ofertas[carta_id] = pacote[carta_id] = (minimo, caminho)
            print(f"{colecao}: {len(achadas)}/{sum(c[1] == colecao for c in cartas)} cartas com preço na MYP")
        gravar_ofertas(conn, pacote)
        # Troca já com os menores preços: se a rodada morrer no meio do rodízio (~4 h), o dia não fica sem eles
        trocar_snapshot(conn)
        print(f"{len(ofertas)}/{len(cartas)} cartas atualizadas; snapshot recriado")

        medios = rodizio_preco_medio(conn, ofertas, regras, intervalo)
        trocar_snapshot(conn)
        print(f"{medios} preços médios buscados; snapshot recriado")


def gravar_ofertas(conn, ofertas):
    """Grava (e commita) as menores ofertas. O médio já buscado fica (o rodízio renova); quem nunca teve médio usa o menor."""
    if ofertas:
        conn.cursor().executemany(
            """INSERT INTO precos_principal AS p (carta_id, preco_minimo, preco_medio, preco_maximo, ultima_atualizacao)
               VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP)
               ON CONFLICT (carta_id) DO UPDATE SET
                   preco_minimo = LEAST(EXCLUDED.preco_minimo, CASE WHEN p.medio_atualizado_em IS NULL
                                        THEN EXCLUDED.preco_medio ELSE p.preco_medio END),
                   preco_medio = CASE WHEN p.medio_atualizado_em IS NULL THEN EXCLUDED.preco_medio ELSE p.preco_medio END,
                   preco_maximo = CASE WHEN p.medio_atualizado_em IS NULL THEN EXCLUDED.preco_maximo ELSE p.preco_maximo END,
                   ultima_atualizacao = EXCLUDED.ultima_atualizacao""",
            [(carta_id, minimo, minimo, minimo) for carta_id, (minimo, _) in ofertas.items()],
        )
    conn.commit()


def trocar_snapshot(conn):
    """Troca atômica da Shadow Table (doc §5.1): leitores veem o snapshot antigo ou o novo, nunca pela metade."""
    with conn.transaction():
        conn.execute("TRUNCATE TABLE precos_snapshot")
        conn.execute(
            """INSERT INTO precos_snapshot (carta_id, preco_minimo, preco_medio, preco_maximo, ultima_atualizacao)
               SELECT carta_id, preco_minimo, preco_medio, preco_maximo, ultima_atualizacao FROM precos_principal"""
        )


NUNCA = datetime.min.replace(tzinfo=timezone.utc)  # medio_atualizado_em é TIMESTAMPTZ (datetime com fuso)


def ordem_rodizio(ofertas, datas, lote):
    """As `lote` cartas com oferta hoje cujo médio é o mais antigo (nunca buscado = primeiro); empate pelo id."""
    return sorted(ofertas, key=lambda c: (datas.get(c) or NUNCA, c))[:lote]


def rodizio_preco_medio(conn, ofertas, regras, intervalo):
    """Abre a página de um lote de cartas e grava o "Preço médio". Commit a cada 100: queda no meio não perde o lote."""
    datas = dict(conn.execute("SELECT carta_id, medio_atualizado_em FROM precos_principal").fetchall())
    buscados = 0
    for carta_id in ordem_rodizio(ofertas, datas, LOTE_MEDIO):
        minimo, caminho = ofertas[carta_id]
        if not permitido(regras, caminho):
            continue
        try:
            medio = preco_medio_produto(baixar(SITE + caminho))
        except Exception as e:  # data não muda: a carta volta no começo da fila amanhã
            print(f"{carta_id}: erro na página da carta ({e})", file=sys.stderr)
            continue
        finally:
            time.sleep(intervalo)
        if medio is None:  # página sem preço médio: menor oferta, e a carta vai para o fim da fila
            medio = minimo
        conn.execute(
            """UPDATE precos_principal SET preco_medio = %s, preco_maximo = %s, preco_minimo = LEAST(%s, %s),
                   medio_atualizado_em = CURRENT_TIMESTAMP WHERE carta_id = %s""",
            (medio, medio, minimo, medio, carta_id),
        )
        buscados += 1
        if buscados % 100 == 0:
            conn.commit()
    conn.commit()
    return buscados


def selftest():
    def amostra(nome):
        caminho = os.path.join(os.path.dirname(os.path.abspath(__file__)), "amostras_myp", nome)
        return list(ler_listagem(open(caminho, encoding="utf-8").read()).values())

    # 151: sem anúncio "outros" e sem a carta de metal (205/165p1)
    anuncios = amostra("listagem_151.html")
    assert [a[:3] for a in anuncios] == [("207", "Energia Psíquica", 34.99), ("205", "Mew ex", 45.0), ("199", "Charizard ex", 1800.0)], anuncios
    assert anuncios[2][3] == "/pokemon/produto/206072/charizard-ex"
    achadas = casar([("sv03.5-199", "199/165", "Charizard ex"), ("sv03.5-001", "001/165", "Bulbasaur")], anuncios)
    assert {k: a[2] for k, a in achadas.items()} == {"sv03.5-199": 1800.0}

    # Coleção Clássica: nomes em inglês no catálogo, quatro cartas com o número 15
    catalogo = [("cel25c-4_A", "4", "Charizard"), ("cel25c-24_A", "24", "_____'s Pikachu"),
                ("cel25c-15_A1", "15", "Venusaur"), ("cel25c-15_A2", "15", "Here Comes Team Rocket!"),
                ("cel25c-15_A3", "15", "Rocket's Zapdos"), ("cel25c-15_A4", "15", "Claydol")]
    precos = {k: a[2] for k, a in casar(catalogo, amostra("listagem_classic.html")).items()}
    assert precos == {"cel25c-4_A": 799.99, "cel25c-24_A": 130.0, "cel25c-15_A1": 46.0,
                      "cel25c-15_A3": 50.0, "cel25c-15_A4": 2.0}, precos  # "Lá vem a Equipe Rocket!" não bate o nome; Pikachu 24 tem 2 produtos (EN R$ 160, PT R$ 130)

    caminho = os.path.join(os.path.dirname(os.path.abspath(__file__)), "amostras_myp", "produto_mew.html")
    assert preco_medio_produto(open(caminho, encoding="utf-8").read()) == 404.22
    assert preco_medio_produto("<html>sem resumo</html>") is None

    # Lista de edições (página 1 de /pokemon/edicoes)
    caminho = os.path.join(os.path.dirname(os.path.abspath(__file__)), "amostras_myp", "edicoes.html")
    edicoes = ler_edicoes(open(caminho, encoding="utf-8").read())
    assert len(edicoes) == 48 and edicoes[0] == ("reinado-delta", "Reinado Delta", "Delta Reign"), edicoes[:2]
    assert ("mega-evolucao-fogo-fantasmagorico", "Mega Evolução — Fogo Fantasmagórico") in [e[:2] for e in edicoes]
    colecoes = [("sv08.5", "Evoluções Prismáticas"), ("me02", "Fogo Fantasmagórico"), ("me01", "Megaevolução"),
                ("sv09", "Amigos de Jornada"), ("xy12", "Evoluções"), ("ex11", "Delta Species"), ("hgss4", "Triumphant")]
    slugs, ambiguas = casar_colecoes(colecoes, edicoes + [("delta-species-jp", "Delta Species", "")])
    assert slugs == {"sv08.5": "escarlate-e-violeta-evolucoes-prismaticas", "me02": "mega-evolucao-fogo-fantasmagorico",
                     "me01": "megaevolucao", "sv09": "escarlate-e-violeta-amigos-de-jornada",
                     "ex11": "delta-species-jp"}, slugs  # Reinado Delta (Delta Reign) não confunde com Delta Species
    assert ambiguas == {}, ambiguas  # Evoluções (xy12) não casa com Evoluções Prismáticas; Triumphant não está na página 1
    slugs, ambiguas = casar_colecoes([("ex11", "Delta Species")], [("a", "Delta Species", ""), ("b", "X", "Delta Species")])
    assert slugs == {} and ambiguas == {"ex11": ["a", "b"]}

    robots = """User-agent: *
Allow: /
Disallow: /api/
Disallow: /produto/search$
Disallow: /*/mensagem

User-agent: GPTBot
User-agent: ClaudeBot
Disallow: /
Crawl-delay: 10
"""
    regras, atraso = regras_robots(robots)
    assert atraso is None
    assert permitido(regras, "/pokemon/escarlate-e-violeta-151?page=2&sort=-codigoproduto")
    assert not permitido(regras, "/api/precos")
    assert not permitido(regras, "/produto/search") and permitido(regras, "/produto/searchx")
    assert not permitido(regras, "/Nietto/mensagem?idproduto=1")
    regras, atraso = regras_robots(robots, "ClaudeBot")
    assert not permitido(regras, "/pokemon/escarlate-e-violeta-151") and atraso == 10
    # Códigos com letras (2026-11-17): a página 1 de swsh4.5/swsh9 só tinha SV/TG e voltava vazia; promos têm SWSH/XY.
    # XY Promos: amostra real (xy99/211, xy99/183 e xy99 = 3 anúncios; xy98 em dois produtos → o mais barato)
    xyp = amostra("listagem_xyp.html")
    assert ("xy98", "M Aerodactyl EX", 100.0, "/pokemon/produto/441806/m-aerodactyl-ex") in xyp, xyp
    achadas = casar([("xyp-XY98", "XY98/211", "M Aerodactyl EX"), ("xyp-XY01", "XY01/211", "Chespin")], xyp)
    assert {k: a[2] for k, a in achadas.items()} == {"xyp-XY98": 100.0}, achadas
    # Outros formatos vistos nas listagens de 17/11 (só o id do anúncio muda; o resto do item vem da amostra XY98)
    caminho = os.path.join(os.path.dirname(os.path.abspath(__file__)), "amostras_myp", "listagem_xyp.html")
    modelo = next(i for i in open(caminho, encoding="utf-8").read().split('<li class="stream-item"') if '"pokemon_pr-xy_xy98"' in i)
    for ga, numero in [("pokemon_shf_sv122/122", "sv122"), ("pokemon_brs_tg05/tg30", "tg5"), ("pokemon_swshp_swsh307", "swsh307"),
                       ("pokemon_xy_214/xy-p", "214"), ("pokemon_pr-xy_xy94p1", None), ("pokemon_mew_205/165p1", None)]:
        lidos = list(ler_listagem('<li class="stream-item"' + modelo.replace("pokemon_pr-xy_xy98", ga)).values())
        assert [a[0] for a in lidos] == ([numero] if numero else []), (ga, lidos)  # p1 = variante, fica de fora
    assert numero_base("004/102") == "4" and numero_base("SWSH001/307") == "swsh1" and numero_base("0") == "0"

    # Rodízio do preço médio: nunca buscado primeiro, depois o mais antigo; só cartas com oferta hoje
    ofertas = {"a": (1, "/x"), "b": (1, "/x"), "c": (1, "/x"), "d": (1, "/x")}
    datas = {"a": datetime(2026, 11, 10, tzinfo=timezone.utc), "b": None, "c": datetime(2026, 11, 1, tzinfo=timezone.utc), "z": None}
    assert ordem_rodizio(ofertas, datas, 3) == ["b", "d", "c"], ordem_rodizio(ofertas, datas, 3)
    print("selftest ok")


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
    elif "--colecoes" in sys.argv:
        mostrar_colecoes()
    else:
        main()
