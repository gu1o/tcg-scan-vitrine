"""Importa coleções do TCGdex para colecoes/cartas. Idempotente.

Uso:  python importar_colecao.py sv03.5 [outra_colecao ...]   (em português)
      python importar_colecao.py --todas   (catálogo inteiro: PT e, onde o PT não tem imagem, EN; rodar de novo
                                            traz as coleções novas)
      python importar_colecao.py --pokemontcg cel25c   (coleção sem imagens no TCGdex; dados em inglês)
"""
import os
import sys
import json
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import psycopg

API = "https://api.tcgdex.net/v2"
SERIES_IGNORADAS = {"tcgp"}  # Pokémon TCG Pocket: jogo digital, não existe carta física para a câmera
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://tcg:tcg@localhost:5432/tcg")


def get_json(url, tentativas=3):
    # A pokemontcg.io responde 403 ao User-Agent padrão do urllib e dá 500 de vez em quando
    for tentativa in range(tentativas):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "BuscadorTCG/1.0"})
            with urllib.request.urlopen(req, timeout=30) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code < 500 or tentativa == tentativas - 1:
                raise
            time.sleep(2)


def importar(colecao_id, idioma="pt", ja_existem=frozenset()):
    """TCGdex. idioma="pt" é a fonte padrão e sobrescreve; "en" só completa (não troca nome PT por inglês).

    Devolve quantas cartas com imagem a coleção tinha (0 = nada a reconhecer, não grava).
    """
    colecao = get_json(f"{API}/{idioma}/sets/{colecao_id}")
    total = colecao["cardCount"]["official"]
    # Sem imagem não há o que reconhecer. A listagem não traz raridade: busca carta a carta em paralelo
    faltando = [c for c in colecao["cards"] if c.get("image") and c["id"] not in ja_existem]
    if not faltando:
        return 0
    with ThreadPoolExecutor(16) as pool:
        detalhes = list(pool.map(lambda c: get_json(f"{API}/{idioma}/cards/{c['id']}"), faltando))

    cartas = [
        # official = 0 em algumas coleções especiais: aí vai só o número impresso
        (c["id"], colecao_id, f'{c["localId"]}/{total:03d}' if total else c["localId"], c["name"], c.get("rarity"),
         c["image"] + "/high.png")
        for c in detalhes
    ]
    gravar(colecao_id, colecao["name"], total, colecao.get("releaseDate"), cartas, len(colecao["cards"]),
           atualizar=idioma == "pt")
    return len(cartas)


def importar_todas():
    """Catálogo inteiro. 1º PT; 2º EN para as coleções que o PT não tem (anteriores a 2011) e para as cartas
    que o PT lista sem imagem. Coleções que já estavam no banco por outra fonte (ex. cel25c via pokemontcg) ficam."""
    with psycopg.connect(DATABASE_URL) as conn:
        no_banco = {r[0] for r in conn.execute("SELECT id FROM colecoes")}
    ignorar = {s["id"] for idioma in ("pt", "en") for serie in SERIES_IGNORADAS
               for s in get_json(f"{API}/{idioma}/series/{serie}")["sets"]}

    feitas_pt, erros = set(), []
    for idioma in ("pt", "en"):
        for s in get_json(f"{API}/{idioma}/sets"):
            cid = s["id"]
            if cid in ignorar or (idioma == "en" and cid in no_banco and cid not in feitas_pt):
                continue
            try:
                ja_existem = set()
                if idioma == "en":
                    with psycopg.connect(DATABASE_URL) as conn:
                        ja_existem = {r[0] for r in conn.execute("SELECT id FROM cartas WHERE colecao_id = %s", (cid,))}
                if importar(cid, idioma, ja_existem) and idioma == "pt":
                    feitas_pt.add(cid)
            except Exception as e:  # uma coleção com erro não derruba a carga inteira
                erros.append(cid)
                print(f"{cid} ({idioma}): ERRO {e}", file=sys.stderr)
    if erros:
        print(f"Coleções com erro (rode de novo depois): {' '.join(erros)}", file=sys.stderr)


def importar_pokemontcg(colecao_id):
    """pokemontcg.io (inglês), para coleções que o TCGdex lista sem imagem (ex. Celebrações Coleção Clássica).

    numero = o número impresso, sem total: na Coleção Clássica cada carta mantém o da coleção original (4/102, 15/62...).
    """
    url = f"https://api.pokemontcg.io/v2/cards?q=set.id:{colecao_id}&select=id,name,number,rarity,images,set&pageSize=250"
    dados = get_json(url)["data"]
    s = dados[0]["set"]
    cartas = [(c["id"], colecao_id, c["number"], c["name"], c.get("rarity"), c["images"]["large"]) for c in dados]
    gravar(colecao_id, s["name"], s["printedTotal"], s["releaseDate"].replace("/", "-"), cartas, len(dados))


def gravar(colecao_id, nome, total, lancamento, cartas, encontradas, atualizar=True):
    """atualizar=False só insere o que falta (complemento em inglês não troca o nome em português)."""
    conflito_colecao = ("DO UPDATE SET nome = EXCLUDED.nome, total_cartas = EXCLUDED.total_cartas, "
                        "data_lancamento = EXCLUDED.data_lancamento") if atualizar else "DO NOTHING"
    conflito_carta = ("DO UPDATE SET numero = EXCLUDED.numero, nome = EXCLUDED.nome, "
                      "raridade = EXCLUDED.raridade, "
                      # o motor troca /pt/ por /en/ quando a arte PT dá 404 (reconhecedor.py): o reimport não desfaz
                      "url_imagem = CASE WHEN cartas.url_imagem = replace(EXCLUDED.url_imagem, '/pt/', '/en/') "
                      "THEN cartas.url_imagem ELSE EXCLUDED.url_imagem END") if atualizar else "DO NOTHING"
    with psycopg.connect(DATABASE_URL) as conn:
        conn.execute(
            f"""INSERT INTO colecoes (id, nome, total_cartas, data_lancamento) VALUES (%s, %s, %s, %s)
                ON CONFLICT (id) {conflito_colecao}""",
            (colecao_id, nome, total, lancamento),
        )
        conn.cursor().executemany(
            f"""INSERT INTO cartas (id, colecao_id, numero, nome, raridade, url_imagem) VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) {conflito_carta}""",
            cartas,
        )
    print(f"{colecao_id} ({nome}): {len(cartas)} cartas importadas, {encontradas - len(cartas)} sem imagem ou já no banco")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    if sys.argv[1] == "--todas":
        importar_todas()
        sys.exit()
    fonte = importar_pokemontcg if sys.argv[1] == "--pokemontcg" else importar
    for cid in sys.argv[2 if fonte is importar_pokemontcg else 1:]:
        fonte(cid)
