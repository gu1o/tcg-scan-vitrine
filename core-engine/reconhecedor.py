"""Motor de reconhecimento: lê 1 JSON por linha do stdin, responde 1 JSON por linha no stdout.

Uso:  python reconhecedor.py            (modo servidor, usado pelo server.js)
      python reconhecedor.py --selftest (valida o matching com frames simulados)
"""
import os
import sys
import json
import time
import base64
import urllib.error
import urllib.request
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import cv2
import psycopg
import faiss

# Parâmetros de calibragem (doc §7)
DISTANCIA_HAMMING_MAX = 40
# Votos mínimos para aceitar. Era 35 com o índice antigo; no catálogo inteiro o LSH acha menos vizinhos e um frame
# de webcam (perspectiva, desfoque) fica em 10-60 votos, enquanto a melhor carta errada fica em 1-12 (bench 05/11)
MIN_MATCHES = 15
# ...e precisa ter pelo menos isto vezes os votos da melhor carta de OUTRO nome (protege o corte baixo)
RAZAO_MIN_SEGUNDO = 3
TAMANHO_ROI = (250, 350)  # largura x altura do recorte enviado pelo painel
# Índice FAISS IndexBinaryIVF (desde 24/11; antes FLANN LSH t12/k24, que usava 4,7 GB de RAM e era refeito a cada boot).
# Os descritores são agrupados em FAISS_NLIST grupos; cada ponto do frame compara (Hamming exato) com os FAISS_NPROBE
# grupos mais próximos. Mais grupos consultados = mais votos e mais lento. Bench 24/11 (154 frames simulados, i7-8665U):
#   FLANN t12/k24: 4,66 GB, boot 44 s, 33 ms/frame · FAISS 4096/8, 2 threads: 0,45 GB, boot <2 s, 42 ms/frame,
#   mesmos acertos e mais votos na carta certa (mediana 132 vs 93). 16384 grupos: treino de 29 min, sem ganho que valha.
FAISS_NLIST = 4096
FAISS_NPROBE = 8
# Com 8 threads o FAISS ficou 5-8x MAIS LENTO que com 2 (disputa do OpenMP entre 500 consultas pequenas)
FAISS_THREADS = 2
# Reimpressão com a mesma arte (Charizard Base Set / Evolutions / Classic Collection) divide os votos entre as cartas
# e nenhuma passa de MIN_MATCHES. Soma os votos das cartas com o MESMO NOME do 1º lugar que tiveram pelo menos isto
# (ruído de uma carta qualquer ≈ 3 votos). Exibe o 1º lugar: entre reimpressões, a coleção pode sair trocada.
MIN_VOTOS_REIMPRESSAO = 10

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://tcg:tcg@localhost:5432/tcg")
PASTA = Path(__file__).parent
PASTA_CACHE = PASTA / "imagens_cache"

orb = cv2.ORB_create(nfeatures=500)
# Descritores ORB já calculados, por id de carta: o boot só roda o ORB nas cartas novas.
# Mudou o ORB ou o TAMANHO_ROI → a versão muda e o cache é refeito. Apagar o arquivo também força refazer.
CACHE_DESCRITORES = PASTA_CACHE / "descritores.npz"
VERSAO_DESCRITORES = f"orb500-{TAMANHO_ROI[0]}x{TAMANHO_ROI[1]}"
# Índice FAISS salvo (o FLANN não salvava): o boot só lê o arquivo. O .json guarda as cartas na ordem das linhas do índice
INDICE_FAISS = PASTA_CACHE / "indice_faiss.idx"
INDICE_FAISS_CARTAS = PASTA_CACHE / "indice_faiss.json"
VERSAO_INDICE = f"{VERSAO_DESCRITORES}-ivf{FAISS_NLIST}"
faiss.omp_set_num_threads(FAISS_THREADS)


def log(msg):
    print(f"[reconhecedor] {msg}", file=sys.stderr, flush=True)


def ler_imagem(arquivo, modo):
    """cv2.imread com bytes lidos pelo Python: no Windows o imread/imwrite do OpenCV falha (None/False, sem erro)
    em caminho com acento, ex.: "Área de Trabalho". None se o arquivo não abre ou não é imagem."""
    try:
        return cv2.imdecode(np.fromfile(arquivo, np.uint8), modo)
    except (OSError, cv2.error):  # cv2.error: arquivo vazio (boot interrompido)
        return None


def imagem_referencia(carta, tentativas=4):
    """Imagem em cinza já na escala da ROI. Baixa da url_imagem só na primeira vez.

    Falhou depois das tentativas → None: a carta fica fora deste boot e é baixada no próximo.
    Uma imagem não pode derrubar o motor (o gateway cai junto).
    """
    arquivo = PASTA_CACHE / f'{carta["id"]}.png'
    # Marca de 404 de um boot anterior: a imagem não existe no CDN, não pergunta de novo a cada boot.
    # Apague os *.404 do imagens_cache/ para tentar de novo (ex.: o TCGdex publicou a imagem)
    sem_imagem = arquivo.with_suffix(".404")
    if sem_imagem.exists():
        return None
    if arquivo.exists():
        img = ler_imagem(arquivo, cv2.IMREAD_GRAYSCALE)
        if img is not None:
            return img
        log(f'cache corrompido, baixando de novo: {carta["id"]}')  # ex.: arquivo vazio de um boot interrompido
    url = carta["url_imagem"]
    tentativa = 0
    while True:
        try:
            # images.pokemontcg.io responde 403 ao User-Agent padrão do urllib
            req = urllib.request.Request(url, headers={"User-Agent": "BuscadorTCG/1.0"})
            with urllib.request.urlopen(req, timeout=30) as r:
                img = cv2.imdecode(np.frombuffer(r.read(), np.uint8), cv2.IMREAD_GRAYSCALE)
            if img is None:
                raise ValueError("imagem inválida")
            break
        except Exception as e:  # 503 do CDN em carga de milhares de imagens, timeout, arquivo corrompido
            # 404: o TCGdex lista a imagem mas ela não existe; tentar de novo não adianta
            nao_existe = isinstance(e, urllib.error.HTTPError) and e.code == 404
            if nao_existe and "/pt/" in url:
                # O TCGdex às vezes não publica a arte em PT, mas tem a EN (mesma arte, muda só o texto):
                # 155 de 157 dos 404 em 13/11. A URL nova vai para o banco (overlay usa ela) antes do cache, abaixo
                url = url.replace("/pt/", "/en/")
                continue  # não conta como tentativa
            if nao_existe:
                sem_imagem.touch()
                return None
            tentativa += 1
            if tentativa == tentativas:
                log(f'imagem indisponível, carta fora deste boot: {carta["id"]} ({e})')
                return None
            time.sleep(2 ** (tentativa - 1))
    # Mesma escala do recorte da webcam, para os pontos ORB baterem
    img = cv2.resize(img, TAMANHO_ROI, interpolation=cv2.INTER_AREA)
    if url != carta["url_imagem"]:
        # Banco ANTES do cache: com a imagem no cache o motor não baixa de novo e nunca mais corrigiria a URL.
        # Falhou → usa a imagem neste boot mas não grava no cache: o próximo boot tenta tudo de novo
        try:
            with psycopg.connect(DATABASE_URL) as conn:
                conn.execute("UPDATE cartas SET url_imagem = %s WHERE id = %s", (url, carta["id"]))
            log(f'{carta["id"]}: sem arte em PT, url_imagem trocada para a versão EN')
        except psycopg.Error as e:
            log(f'{carta["id"]}: falha ao gravar url_imagem EN, fora do cache neste boot ({e})')
            return img
    # Grava num temporário e renomeia: boot interrompido no meio não deixa PNG vazio no cache
    temporario = arquivo.with_suffix(".tmp.png")
    temporario.write_bytes(cv2.imencode(".png", img)[1].tobytes())
    os.replace(temporario, arquivo)
    return img


def ler_cache_descritores():
    """{carta_id: descritores} do boot anterior, ou {} se não houver cache válido."""
    try:
        with np.load(CACHE_DESCRITORES) as z:
            if str(z["versao"]) != VERSAO_DESCRITORES:
                return {}
            fins = np.cumsum(z["contagens"])[:-1]
            return dict(zip(z["ids"].tolist(), np.split(z["descritores"], fins)))
    except (OSError, KeyError, ValueError) as e:  # sem arquivo, ou arquivo de um boot interrompido
        if CACHE_DESCRITORES.exists():
            log(f"cache de descritores ilegível, refazendo ({e})")
        return {}


def gravar_cache_descritores(itens):
    temporario = CACHE_DESCRITORES.with_suffix(".tmp")
    with open(temporario, "wb") as f:  # arquivo aberto: o np.savez não acrescenta ".npz" ao nome
        np.savez(f, versao=VERSAO_DESCRITORES, ids=np.array([c["id"] for c, _ in itens]),
                 contagens=np.array([len(d) for _, d in itens]), descritores=np.vstack([d for _, d in itens]))
    os.replace(temporario, CACHE_DESCRITORES)


def montar_indice(descritores):
    """Índice FAISS das cartas de `descritores` ({id: des}, só cartas do catálogo atual) → (índice, ids na ordem do índice).

    Reaproveita o índice salvo: carta nova é só acrescentada no fim (sem retreinar); versão diferente, arquivo
    ilegível ou carta removida do catálogo → refaz do zero (treino ~1 min + add ~2 min no i7; mais em VPS fraca).
    """
    try:
        salvo = json.loads(INDICE_FAISS_CARTAS.read_text())
        indice = faiss.read_index_binary(str(INDICE_FAISS))
        ids = salvo["ids"]
        # ntotal confere o par .idx/.json (boot interrompido entre as duas gravações)
        valido = (salvo["versao"] == VERSAO_INDICE and set(ids) <= descritores.keys()
                  and indice.ntotal == sum(len(descritores[i]) for i in ids))
    except (OSError, ValueError, KeyError, RuntimeError):  # sem arquivo, ou arquivo de um boot interrompido
        valido = False
    if not valido:
        log(f"montando o índice FAISS de {len(descritores)} cartas (só quando o catálogo muda de versão)...")
        todos = np.vstack(list(descritores.values()))
        indice = faiss.IndexBinaryIVF(faiss.IndexBinaryFlat(256), 256, FAISS_NLIST)
        amostra = np.random.default_rng(0).choice(len(todos), min(len(todos), FAISS_NLIST * 64), replace=False)
        indice.train(todos[np.sort(amostra)])
        ids = []
    no_indice = set(ids)
    novas = [i for i in descritores if i not in no_indice]  # ordem do ORDER BY id
    if novas:
        if valido:
            log(f"acrescentando {len(novas)} cartas ao índice FAISS")
        indice.add(np.vstack([descritores[i] for i in novas]))
        ids = ids + novas
        for destino, gravar in ((INDICE_FAISS, lambda t: faiss.write_index_binary(indice, str(t))),
                                (INDICE_FAISS_CARTAS, lambda t: t.write_text(json.dumps({"versao": VERSAO_INDICE, "ids": ids})))):
            temporario = destino.with_suffix(".tmp")
            gravar(temporario)
            os.replace(temporario, destino)
    indice.nprobe = FAISS_NPROBE
    return indice, ids


def carregar_catalogo():
    """Pre-warm: { "cartas": [...], "dono": idx_carta_por_linha_do_indice, "indice": FAISS }

    Um índice só, com os descritores do catálogo inteiro (o streamer não escolhe coleção):
    cada ponto do frame acha seu vizinho mais próximo e vota na carta dona dele.
    ponytail: carta removida do catálogo refaz o índice inteiro (raro); se virar rotina, marcar a linha como
    removida em vez de refazer. Reimpressões de mesma arte seguem dividindo votos (doc §8.4).
    """
    with psycopg.connect(DATABASE_URL, row_factory=psycopg.rows.dict_row) as conn:
        cartas = conn.execute("SELECT id, colecao_id, numero, nome, raridade, url_imagem FROM cartas ORDER BY id").fetchall()

    PASTA_CACHE.mkdir(exist_ok=True)
    sem_imagem = sum(1 for c in cartas if (PASTA_CACHE / f'{c["id"]}.404').exists())
    faltando = sum(1 for c in cartas if not (PASTA_CACHE / f'{c["id"]}.png').exists()) - sem_imagem
    if faltando:
        log(f"baixando {faltando} imagens (só no primeiro boot)...")
    if sem_imagem:
        log(f"{sem_imagem} cartas sem imagem no TCGdex (404), fora do reconhecimento")

    descritores = ler_cache_descritores()
    novas = [c for c in cartas if c["id"] not in descritores]
    with ThreadPoolExecutor(8) as pool:  # 16 em paralelo levava 503 do CDN do TCGdex
        imagens = list(pool.map(imagem_referencia, novas))
    calculadas = 0
    for carta, img in zip(novas, imagens):
        if img is None:
            continue
        _, des = orb.detectAndCompute(img, None)
        if des is None:
            log(f'sem pontos ORB, ignorada: {carta["id"]}')
            continue
        descritores[carta["id"]] = des
        calculadas += 1

    itens = [(c, descritores[c["id"]]) for c in cartas if c["id"] in descritores]  # ORDER BY id: cartas novas entram no índice nessa ordem
    if calculadas:
        log(f"ORB calculado em {calculadas} cartas; cache de descritores atualizado")
        gravar_cache_descritores(itens)  # só as cartas do catálogo atual: carta removida do banco sai do cache

    indice, ids = montar_indice({c["id"]: des for c, des in itens})
    por_id = {c["id"]: (c, len(des)) for c, des in itens}
    return {
        "cartas": [por_id[i][0] for i in ids],
        "dono": np.repeat(np.arange(len(ids), dtype=np.int32), [por_id[i][1] for i in ids]),
        "indice": indice,
    }


inicio_boot = time.perf_counter()
catalogo_memoria = carregar_catalogo()
log(f"pronto: {len(catalogo_memoria['cartas'])} cartas em {time.perf_counter() - inicio_boot:.1f}s")


def processar_frame(payload_str):
    inicio = time.perf_counter()
    dados = json.loads(payload_str)
    room_id = dados.get("roomId")
    resposta = {"roomId": room_id, "encontrada": False, "scoreMatches": 0}

    img_bytes = base64.b64decode(dados.get("imageBase64", "").split(",")[-1])
    frame_gray = cv2.imdecode(np.frombuffer(img_bytes, np.uint8), cv2.IMREAD_GRAYSCALE)
    des_frame = None if frame_gray is None else orb.detectAndCompute(frame_gray, None)[1]
    # Quantos pontos ORB o frame tem: carta ~450-500, mesa lisa ~0. O gateway usa para saber se havia
    # uma carta na área quando nada foi reconhecido (carta fora do catálogo)
    resposta["pontosFrame"] = 0 if des_frame is None else len(des_frame)

    if des_frame is not None:
        distancias, linhas = catalogo_memoria["indice"].search(des_frame, 1)
        # -1 = nenhum vizinho nos grupos consultados
        donos = catalogo_memoria["dono"][linhas[:, 0][(distancias[:, 0] < DISTANCIA_HAMMING_MAX) & (linhas[:, 0] >= 0)]]
        if len(donos):
            votos = np.bincount(donos)
            cartas = catalogo_memoria["cartas"]
            ordem = np.argsort(votos)[::-1][:20]
            melhor = int(ordem[0])
            # Reimpressões do 1º: mesmo nome e >= MIN_VOTOS_REIMPRESSAO (mesma arte em outra coleção, ex.: Arcanine
            # Base Set / Base Set 2 / Legendary Collection). O 1º lugar entre elas é quase sorteio a cada frame
            reimpressoes = [k for k in ordem if k != melhor and votos[k] >= MIN_VOTOS_REIMPRESSAO
                            and cartas[k]["nome"] == cartas[melhor]["nome"]]
            # scoreMatches = votos do 1º + das reimpressões dele
            resposta["scoreMatches"] = int(votos[melhor] + sum(votos[k] for k in reimpressoes))
            # Melhor carta de outro nome: ruído (ou carta parecida) para comparar
            resposta["scoreSegundo"] = int(max((votos[k] for k in ordem if cartas[k]["nome"] != cartas[melhor]["nome"]), default=0))
            if resposta["scoreMatches"] > MIN_MATCHES and resposta["scoreMatches"] >= RAZAO_MIN_SEGUNDO * resposta["scoreSegundo"]:
                # variacoes: o gateway mostra as reimpressões no painel para o streamer escolher (ordem = votos)
                resposta.update(encontrada=True, carta=cartas[melhor], variacoes=[cartas[k] for k in reimpressoes])

    # Latência e score saem também nos misses: servem para calibragem (logs_calibragem)
    resposta["latenciaMs"] = round((time.perf_counter() - inicio) * 1000, 2)
    return resposta


def selftest():
    """Frames de webcam simulados (rotação, brilho, JPEG 60%) a partir de cartas em INGLÊS
    (selftest_frames/<id_esperado>.png) contra o catálogo em PT carregado do banco."""
    def frame_simulado(img):
        h, w = img.shape[:2]
        rot = cv2.getRotationMatrix2D((w / 2, h / 2), 4, 1.05)
        img = cv2.warpAffine(img, rot, (w, h), borderMode=cv2.BORDER_REPLICATE)
        img = cv2.convertScaleAbs(img, alpha=0.85, beta=20)
        _, jpg = cv2.imencode(".jpg", img, [cv2.IMWRITE_JPEG_QUALITY, 60])
        return "data:image/jpeg;base64," + base64.b64encode(jpg).decode()

    def reconhecer(img):
        return processar_frame(json.dumps({"roomId": "t", "imageBase64": frame_simulado(img)}))

    for arquivo in sorted((PASTA / "selftest_frames").glob("*.png")):
        esperado = arquivo.stem
        r = reconhecer(cv2.resize(ler_imagem(arquivo, cv2.IMREAD_COLOR), TAMANHO_ROI))
        log(f'{esperado}: score={r["scoreMatches"]} segundo={r.get("scoreSegundo")} latencia={r["latenciaMs"]}ms')
        assert r["encontrada"] and r["carta"]["id"] == esperado, r

    mesa_vazia = np.full((TAMANHO_ROI[1], TAMANHO_ROI[0], 3), 90, np.uint8)
    r = reconhecer(mesa_vazia)
    assert not r["encontrada"], r
    log("selftest OK")


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
        sys.exit()

    # Avisa o gateway que o catálogo carregou (até aqui o painel mostra "carregando catálogo")
    sys.stdout.write(json.dumps({"pronto": True}) + "\n")
    sys.stdout.flush()
    for linha in sys.stdin:
        linha = linha.strip()
        if not linha:
            continue
        try:
            resposta = processar_frame(linha)
        except Exception as e:  # um frame ruim nunca derruba o motor
            resposta = {"encontrada": False, "erro": str(e)}
        sys.stdout.write(json.dumps(resposta, ensure_ascii=False) + "\n")
        sys.stdout.flush()
