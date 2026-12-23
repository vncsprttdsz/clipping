#!/usr/bin/env python3
"""
Clipping Diario - Consumo
Puxa noticias de varios veiculos, filtra pela cobertura (lida de keywords.yaml)
e gera um digest ordenado por relevancia.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import socket
import sys
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import List, Optional

try:
    import feedparser
except ImportError:
    sys.exit("Faltando dependencia: pip install feedparser")

try:
    import yaml
except ImportError:
    sys.exit("Faltando dependencia: pip install pyyaml")

try:
    import requests
    from bs4 import BeautifulSoup
    HAS_HTML = True
except ImportError:
    HAS_HTML = False


# ============================================================
# Configuracao
# ============================================================

KEYWORDS_FILE = Path(__file__).parent / "keywords.yaml"
SEEN_DB = Path.home() / ".valor_clipping_seen.json"
USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"

FEED_TIMEOUT = 10

# Busca de feeds em paralelo. Eram 65 feeds em serie: com o timeout abaixo o
# pior caso passava de 20 min, e a mediana observada do run era 14 min, quase
# tudo espera de rede. Como o gargalo e I/O, threads resolvem (o GIL e
# liberado durante o socket).
#
# 8 workers e deliberadamente conservador: ~20 dos feeds sao news.google.com e
# paralelismo alto demais convida 429/403 do Google, que custaria mais caro
# que a espera economizada.
FEED_WORKERS = 8

# feedparser.parse(url) NAO aceita timeout e usa urllib, que herda o timeout
# default do socket - que e None, ou seja, infinito. Em serie isso "so"
# travava o run; em paralelo um feed pendurado ocupa um worker ate o fim.
# 20s e generoso de proposito: FEED_TIMEOUT (10s) derrubaria feeds lentos que
# hoje funcionam, trocando latencia por perda de cobertura.
FEED_SOCKET_TIMEOUT = 20
socket.setdefaulttimeout(FEED_SOCKET_TIMEOUT)

# Scoring por região do texto (reduz falso positivo de RSS longo)
LEAD_CHARS = 500
BODY_CHARS = 3000

# Score minimo para a materia entrar no JSON final.
# title=20, lead=8, body=2. Com piso 8, uma materia precisa casar no TITULO ou
# no LEAD para entrar; match isolado no corpo (2 pts) nao basta. Motivo: os
# feeds (O Globo em especial) injetam manchetes relacionadas DENTRO do texto
# ("Anvisa aprova 5 novas canetas a base de semaglutida" no meio de uma materia
# sobre agua com gas), o que gerava dezenas de falsos positivos de corpo.
MIN_SCORE_KEEP = 8
ECONOMY_SECTOR = "Economia"
# Setores que so olham titulo e lead (sem body). Reforma Tributaria saiu de
# Economia e herdou a regra: IBS/CBS aparecem no corpo de qualquer texto de
# negocios, entao match no body seria ruido.
ECONOMY_SECTORS = {ECONOMY_SECTOR, "Reforma Tributária"}

JUNK_TITLES = {
    "curtas", "giro", "resumo", "resumo do dia", "giro do dia",
    "painel", "noticias em tempo real", "últimas notícias",
    "a hora", "a hora do mercado", "panorama",
}

GLOBAL_SECTOR_NAME = "Global Consumer"

BR_ONLY_SECTORS = {
    "Fashion", "Joias", "E-commerce", "Varejo Alimentar", "Academias",
    "Cosméticos", "Farmácias", "Economia", "Reforma Tributária",
    "Material de Construção",
    "Eletrônicos", "Viagens", "Pet", "Wellness e Esportes",
}

# Limita excesso de matérias de tópicos recorrentes no JSON final.
TOPIC_CAPS = {
    "jornada_trabalho": 12,
    "desenrola": 8,
    # Bets: ~9 materias/dia desde a proibicao (out/2026). Conta HISTORIAS, nao
    # materias, e quem fica e quem tem mais relevancia (rank). Angulo de
    # consumo no titulo fica fora do limite (_TOPIC_BYPASS_POR_TOPICO).
    "bets": 15,
}

# Alem das empresas cobertas, termos que tiram a materia do limite de um
# topico especifico. Bets: o que importa para o varejo e o efeito no consumo
# ("Consumo em supermercados cresce 6,5% apos proibicao das bets", "Assai ja
# sente aumento de vendas com fim das bets"), nao a briga regulatoria.
_TOPIC_BYPASS_POR_TOPICO = {
    "bets": re.compile(
        r"\b(varejo|varejistas?|consumo|consumidor(es)?|supermercados?|vendas|"
        r"abras|comercio|compras|atacarejo|renda|orcamento das familias)\b"),
}

# Se a matéria cita diretamente empresas cobertas no título, ela não deve
# ser limitada pelo cap de tópico.
TOPIC_CAP_BYPASS_TERMS = {
    "mercado livre", "mercadolibre", "meli", "mercado pago",
    "magalu", "mglu", "casas bahia", "amazon", "shopee",
    "shein", "temu", "aliexpress",
    "renner", "lren", "c&a", "ceab", "riachuelo", "guararapes",
    "azzas", "arezzo", "hering", "havan", "farm rio",
    "assai", "assaí", "gpa", "pao de acucar", "pão de açúcar",
    "carrefour", "atacadao", "atacadão", "grupo mateus",
    "rd saude", "rd saúde", "raia", "drogasil", "pague menos",
    "panvel", "natura", "boticario", "boticário", "vivara",
    "track&field", "track field", "smart fit", "petz", "cobasi",
}
# Nota: termos genéricos demais (reserva, farm, life, soma) foram retirados
# do bypass de propósito. Como substring/palavra eles casavam contexto errado
# ("reserva de energia", "farmácia", "lifestyle", "somando") e furavam o cap
# por engano. As marcas reais (Farm, Reserva) entram no clipping pelo próprio
# matching de setor (Fashion), que não tem topic capado, então o bypass é
# irrelevante para elas. "farm rio" fica como termo inequívoco da marca.

# Regex de bypass com fronteira de palavra. Usamos (?<!\w) ... (?!\w) em vez
# de \b porque alguns termos têm "&" (c&a, track&field), onde \b se comporta
# de forma inesperada.
_TOPIC_CAP_BYPASS_RE = re.compile(
    "|".join(
        rf"(?<!\w){re.escape(_t)}(?!\w)"
        for _t in sorted(TOPIC_CAP_BYPASS_TERMS, key=len, reverse=True)
    )
)

# Dominios bloqueados - URLs desses sites sao descartadas
# UOL puro foi removido pois puxa muitas materias antigas.
# Folha (folha.uol.com.br) NAO eh bloqueada - eh outro veiculo.
_BLOCKED_URL_RE = re.compile(
    r"(noticias\.uol\.com\.br|economia\.uol\.com\.br|esporte\.uol\.com\.br|"
    r"entretenimento\.uol\.com\.br|www\.uol\.com\.br|rss\.uol\.com\.br|"
    r"^https?://uol\.com\.br|//uol\.com\.br)",
    re.IGNORECASE
)


def is_blocked_url(url: str) -> bool:
    """Retorna True se a URL eh de um dominio bloqueado."""
    if not url:
        return False
    if 'folha.uol.com.br' in url:
        return False
    return bool(_BLOCKED_URL_RE.search(url))


# ============================================================
# Allowlist de fontes confiaveis
# ============================================================
# Os feeds tematicos do Google News (ex: "canetas emagrecedoras") buscam o
# termo em TODA a web, trazendo muito ruido: jornais regionais, blogs, FMs,
# redes sociais, portais de fofoca. A allowlist restringe o clipping a
# veiculos de negocios/economia relevantes + alguns especializados. Qualquer
# dominio fora dela e descartado, independentemente do feed de origem.
#
# Match por SUFIXO de dominio, entao "valor.globo.com" cobre subdominios e
# "globo.com" cobre todos os portais Globo. Mantido enxuto de proposito:
# adicionar fonte nova aqui e melhor que deixar a cauda longa entrar.
TRUSTED_SOURCE_DOMAINS = {
    # Globo (Valor, O Globo, Pipeline, Epoca, G1, Marie Claire negocios etc.)
    "globo.com",
    # Folha / Estadao
    "folha.uol.com.br", "estadao.com.br",
    # Revistas / portais de negocios BR
    "veja.abril.com.br", "abril.com.br", "exame.com", "forbes.com.br",
    "neofeed.com.br", "braziljournal.com", "infomoney.com.br",
    "moneytimes.com.br", "seudinheiro.com", "suno.com.br",
    "bloomberglinea.com.br", "cnnbrasil.com.br", "timesbrasil.com.br",
    "jota.info", "mercadoeconsumo.com.br", "diariodocomercio.com.br",
    # Imprensa especializada de varejo digital. Nao estava na allowlist,
    # entao mesmo que aparecesse numa busca do Google News seria descartada.
    "ecommercebrasil.com.br",
    "meioemensagem.com.br", "revistapegn.globo.com",
    # Financeiro internacional
    "wsj.com", "reuters.com", "ft.com", "cnbc.com", "forbes.com",
    "bloomberg.com", "bbc.co.uk", "bbc.com", "economist.com",
    "dowjones.io", "marketwatch.com", "barrons.com",
    # Especializados de saude/farma (relevantes pra tese GLP-1)
    "panoramafarmaceutico.com.br", "guiadafarmacia.com.br", "ictq.com.br",
    "saude.abril.com.br",
    # Hispanicos (via Google News site:)
    "ambito.com", "iproup.com", "eleconomista.com.mx", "elfinanciero.com.mx",
}


def _domain_of(url: str) -> str:
    """Extrai o dominio (sem www) de uma URL."""
    try:
        from urllib.parse import urlparse
        return urlparse(url).netloc.lower().replace("www.", "")
    except Exception:
        return ""


def is_trusted_source(url: str) -> bool:
    """
    True se a URL pertence a um veiculo da allowlist (match por sufixo, cobre
    subdominios). URLs internas do Google News (news.google.com) contam como
    confiaveis pois ainda serao resolvidas para a fonte real via clean_url.
    """
    if not url:
        return False
    dom = _domain_of(url)
    if not dom:
        return False
    # Google News nao-resolvido: deixa passar aqui; a resolucao posterior
    # (clean_url) troca pela fonte real, que sera checada de novo no pipeline.
    if dom.endswith("news.google.com"):
        return True
    return any(dom == d or dom.endswith("." + d) for d in TRUSTED_SOURCE_DOMAINS)


# ============================================================
# Carrega keywords
# ============================================================

def _compile_context_term(term_n: str):
    """
    Compila um termo de contexto (requires_any/requires_none) com tolerância
    a plural. Cada palavra alfabética com 4+ letras ganha um 's?' opcional no
    fim, então 'loja' casa 'loja' e 'lojas', 'hipermercado' casa o plural etc.

    Só mexe em termos de CONTEXTO, nunca no alias principal (que é exato).
    Palavras curtas (<4 letras), com número, ou já terminadas em 's' ficam
    como estão, pra evitar falsos casamentos (ex: 'ibs', 'pis', 'aws').
    """
    palavras = term_n.split()
    partes = []
    for w in palavras:
        esc = re.escape(w)
        # plural opcional só pra palavras alfabéticas, 4+ letras, sem 's' final
        if w.isalpha() and len(w) >= 4 and not w.endswith('s'):
            esc += 's?'
        partes.append(esc)
    padrao = r'\b' + r'\s+'.join(partes) + r'\b'
    return re.compile(padrao)


def load_keywords():
    """Carrega os setores do keywords.yaml."""
    if not KEYWORDS_FILE.exists():
        sys.exit(f"Arquivo nao encontrado: {KEYWORDS_FILE}")
    try:
        with open(KEYWORDS_FILE, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f)
    except yaml.YAMLError as e:
        sys.exit(f"Erro no YAML (verifique indentacao): {e}")

    def _kw_normalize(text: str) -> str:
        nfkd = unicodedata.normalize("NFKD", (text or "").lower())
        return "".join(c for c in nfkd if not unicodedata.combining(c))

    sectors_raw = data.get("sectors", {}) or {}
    sectors = {}

    for sector_name, entries in sectors_raw.items():
        rules = []

        for item in entries:
            if isinstance(item, str):
                alias = item
                req_any = []
                req_none = []
                topic = None
            elif isinstance(item, dict) and "alias" in item:
                alias = item["alias"]
                req_any = item.get("requires_any") or []
                req_none = item.get("requires_none") or []
                topic = item.get("topic")
            else:
                sys.exit(f"Setor {sector_name}: entrada invalida {item}")

            alias_n = _kw_normalize(alias)
            # body_eligible: o alias pode casar no CORPO do texto (não só
            # título/lead). Menções no corpo de textos longos geram muitos
            # falsos positivos por menção incidental (ex: "C6" numa matéria
            # sobre Tesouro Direto, "logística" numa matéria sobre chef de
            # cozinha, "Pfizer" numa matéria sobre vacina de Covid). Por isso
            # só permitimos body match para aliases INEQUÍVOCOS: sem contexto
            # exigido (requires_any/none) E nome longo/composto (>=6 chars ou
            # com espaço), que raramente aparece de passagem. Aliases curtos
            # ou ambíguos só casam em título+lead.
            is_ambiguous = bool(req_any or req_none)
            is_specific = (len(alias_n) >= 6) or (' ' in alias_n) or ('&' in alias_n)
            body_eligible = (not is_ambiguous) and is_specific
            rules.append({
                "alias": alias,
                "requires_any": req_any,
                "requires_none": req_none,
                "topic": topic,
                "_body_eligible": body_eligible,
                "_alias_re": re.compile(rf"\b{re.escape(alias_n)}\b"),
                "_requires_any_re": [
                    _compile_context_term(_kw_normalize(req))
                    for req in req_any
                ],
                "_requires_none_re": [
                    _compile_context_term(_kw_normalize(ban))
                    for ban in req_none
                ],
            })

        sectors[sector_name] = rules
        print(f"[sector] {sector_name}: {len(rules)} aliases", file=sys.stderr)

    return sectors


SECTORS = load_keywords()


# ============================================================
# FEEDS
# ============================================================

FEED_URLS = [
    # ----- Valor Econômico -----
    "https://pox.globo.com/rss/valor/empresas",
    "https://pox.globo.com/rss/valor/financas",
    "https://pox.globo.com/rss/valor/brasil",
    "https://pox.globo.com/rss/valor/legislacao",
    "https://pox.globo.com/rss/valor/politica",
    "https://pox.globo.com/rss/valor",
    "https://www.valor.com.br/rss",

    # ----- Folha de S.Paulo -----
    "https://feeds.folha.uol.com.br/mercado/rss091.xml",
    "https://feeds.folha.uol.com.br/folha/dinheiro/rss091.xml",
    "https://feeds.folha.uol.com.br/poder/rss091.xml",

    # ----- Estadão -----
    "https://www.estadao.com.br/arc/outboundfeeds/feeds/rss/sections/economia/",
    "https://www.estadao.com.br/arc/outboundfeeds/feeds/rss/sections/brasil/",
    "https://www.estadao.com.br/arc/outboundfeeds/feeds/rss/sections/politica/",
    "https://www.estadao.com.br/arc/outboundfeeds/feeds/rss/sections/negocios/",

    # ----- O Globo -----
    "https://pox.globo.com/rss/oglobo/economia",
    "https://pox.globo.com/rss/oglobo/politica",
    "https://pox.globo.com/rss/oglobo/saude",

    # ----- Pipeline Valor (M&A, negocios) -----
    "https://pox.globo.com/rss/pipelinevalor",
    "https://pox.globo.com/rss/pipelinevalor/ultimas",
    "https://pox.globo.com/rss/pipelinevalor/negocios",
    "https://news.google.com/rss/search?q=site:pipelinevalor.globo.com&hl=pt-BR&gl=BR&ceid=BR:pt-419",

    # ----- Outros portais brasileiros -----
    "https://exame.com/feed/",
    "https://veja.abril.com.br/feed",
    "https://veja.abril.com.br/economia/feed",
    "https://www.jota.info/feed",
    "https://mercadoeconsumo.com.br/feed/",
    "https://www.ecommercebrasil.com.br/feed/",
    # Panorama Farmaceutico: especializado em varejo farma (RD Saude, Pague
    # Menos, Panvel, DPSP). Ate dez/2026 so entrava quando caia em alguma
    # busca do Google News (3 materias no historico).
    "https://panoramafarmaceutico.com.br/feed/",
    # O feed traz 10 materias por pagina, ~1 dia; em 15/12 o site publicou 12.
    "https://panoramafarmaceutico.com.br/feed/?paged=2",
    "https://neofeed.com.br/feed/",
    "https://pox.globo.com/rss/epocanegocios",
    "https://forbes.com.br/feed/",
    "https://www.bloomberglinea.com.br/brasil/feed/",
    "https://www.bloomberglinea.com.br/feed/",
    "https://www.cnnbrasil.com.br/economia/feed/",

    # ----- Internacionais -----
    "https://www.cnbc.com/id/10001147/device/rss/rss.html",
    "https://www.forbes.com/business/feed/",
    "http://feeds.bbci.co.uk/news/business/rss.xml",
    "https://www.reutersagency.com/feed/?best-topics=business-finance&post_type=best",
    "https://www.ft.com/rss/home",
    "https://www.ft.com/companies?format=rss",
    "https://feeds.content.dowjones.io/public/rss/RSSMarketsMain",
    "https://feeds.content.dowjones.io/public/rss/RSSWSJD",

    # ----- Google News BR: agregadores por veiculo -----
    "https://news.google.com/rss/search?q=site:valor.globo.com+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:oglobo.globo.com+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:folha.uol.com.br+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:estadao.com.br+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:exame.com+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:veja.abril.com.br+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:epocanegocios.globo.com+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:neofeed.com.br+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:braziljournal.com+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:bloomberglinea.com.br+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:forbes.com.br+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    # Imprensa especializada de varejo. Via Google News alem do feed direto:
    # o feed do Mercado&Consumo so traz os 10 itens mais recentes (cobre
    # poucas horas), e nao da pra verificar daqui qual URL de feed o
    # E-Commerce Brasil usa. O site: cobre 2 dias e ja e padrao comprovado.
    "https://news.google.com/rss/search?q=site:mercadoeconsumo.com.br+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:ecommercebrasil.com.br+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:panoramafarmaceutico.com.br+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    # ICTQ (instituto de pos-graduacao farma): Joomla com RSS desligado (todas
    # as categorias dao 404 em ?format=feed). ~2 materias/semana, quase todas
    # sobre regulacao de GLP-1 manipulado; o site: do Google News pega as
    # mesmas da pagina de ultimas materias, sem precisar de raspagem.
    "https://news.google.com/rss/search?q=site:ictq.com.br+when:2d&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=site:reuters.com+business&hl=en-US&gl=US&ceid=US:en",

    # ----- Google News: Saúde (GLP-1, canetas emagrecedoras) -----
    # Busca temática direta no tema (não depende da palavra "saude" no texto,
    # que é frágil). Pega Ozempic/Mounjaro/Wegovy/canetas em qualquer seção.
    "https://news.google.com/rss/search?q=%22canetas+emagrecedoras%22&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=ozempic+OR+mounjaro+OR+wegovy+brasil&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=%22caneta+emagrecedora%22+OR+semaglutida+OR+tirzepatida&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    # Buscas por seção saúde dos principais veículos
    "https://news.google.com/rss/search?q=saude+site:oglobo.globo.com&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=saude+site:valor.globo.com&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=saude+site:folha.uol.com.br&hl=pt-BR&gl=BR&ceid=BR:pt-419",
    "https://news.google.com/rss/search?q=saude+site:estadao.com.br&hl=pt-BR&gl=BR&ceid=BR:pt-419",
]

EXPERIMENTAL_FEEDS = [
    "https://pox.globo.com/rss/oglobo/negocios",
    # Ámbito e iProUP (Argentina) bloqueiam o feed direto com HTTP 403 a
    # partir dos IPs do runner (WAF regional). A via Google News site: é
    # servida pela infra do Google e contorna o bloqueio.
    #
    # Busca COM TEMA e janela de 2 dias. A versao anterior era "site:X" pura,
    # que devolve as 100 materias "mais relevantes" do site, sem tema e sem
    # data. Para Ambito, El Economista e El Financiero, que publicam centenas
    # por dia, isso eram 100 materias aleatorias de politica e economia, varias
    # com semanas de idade: num run, das 263 coletadas nas tres, nenhuma
    # entrou, e a base de 7 dias tinha so 10 materias das quatro fontes. As de
    # MELI ficavam soterradas. Bonus: cada item do Google News custa 2
    # requisicoes HTTP para resolver a URL, entao eram ~500 por run gastas
    # em ruido.
    #
    # iProUP fica com busca ampla: e focado em fintech/varejo digital (6 das
    # 10 materias vieram dele) e cobre nomes fora do tema, como Uala,
    # Naranja X, Revolut e Despegar Pago.
    "https://news.google.com/rss/search?q=site%3Aiproup.com+when%3A2d&hl=es-419&gl=AR&ceid=AR:es-419",
    "https://news.google.com/rss/search?q=%28%22Mercado+Libre%22+OR+%22Mercado+Pago%22+OR+Galperin+OR+Amazon+OR+%22TikTok+Shop%22+OR+Temu+OR+Shein+OR+Shopee+OR+Nubank%29+site%3Aambito.com+when%3A2d&hl=es-419&gl=AR&ceid=AR:es-419",
    "https://news.google.com/rss/search?q=%28%22Mercado+Libre%22+OR+%22Mercado+Pago%22+OR+Galperin+OR+Amazon+OR+%22TikTok+Shop%22+OR+Temu+OR+Shein+OR+Shopee+OR+Nubank%29+site%3Aeleconomista.com.mx+when%3A2d&hl=es-419&gl=MX&ceid=MX:es-419",
    "https://news.google.com/rss/search?q=%28%22Mercado+Libre%22+OR+%22Mercado+Pago%22+OR+Galperin+OR+Amazon+OR+%22TikTok+Shop%22+OR+Temu+OR+Shein+OR+Shopee+OR+Nubank%29+site%3Aelfinanciero.com.mx+when%3A2d&hl=es-419&gl=MX&ceid=MX:es-419",
    "https://redir.folha.com.br/redir/online/emcimadahora/rss091/*https://www1.folha.uol.com.br/emcimadahora/",
]

HTML_FALLBACK_PAGES = [
    "https://valor.globo.com/empresas/",
    "https://valor.globo.com/financas/",
    "https://valor.globo.com/legislacao/",
    "https://valor.globo.com/politica/",
    "https://pipelinevalor.globo.com/",
    "https://pipelinevalor.globo.com/negocios/",
    "https://www1.folha.uol.com.br/poder/",
    "https://www.estadao.com.br/politica/",
    "https://oglobo.globo.com/politica/",
    "https://www.gov.br/anvisa/pt-br/assuntos/noticias",
    "https://www.gov.br/receitafederal/pt-br/assuntos/noticias",
    "https://oglobo.globo.com/saude/",
    "https://valor.globo.com/saude/",
    "https://www1.folha.uol.com.br/equilibrioesaude/",
    "https://www.estadao.com.br/saude/",
]


# ============================================================
# Data model
# ============================================================

@dataclass
class Article:
    title: str
    summary: str
    url: str
    published: Optional[datetime] = None
    source: str = ""
    matched_sectors: List[str] = field(default_factory=list)
    matched_aliases: List[str] = field(default_factory=list)
    matches: List[dict] = field(default_factory=list)
    score: float = 0.0

    def to_json(self) -> dict:
        d = asdict(self)
        d["published"] = self.published.isoformat() if self.published else None
        return d


# ============================================================
# Helpers
# ============================================================

def normalize(text: str) -> str:
    nfkd = unicodedata.normalize("NFKD", (text or "").lower())
    return "".join(c for c in nfkd if not unicodedata.combining(c))


# Cache em memoria pra evitar resolver a mesma URL 2x no mesmo run
_REDIRECT_CACHE: dict = {}

# User agent realista pro Google News (HEAD/GET genericos retornam 403)
_GOOGLE_UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
              "AppleWebKit/537.36 (KHTML, like Gecko) "
              "Chrome/120.0.0.0 Safari/537.36")


def _decode_google_news_via_batchexecute(gn_art_id: str) -> Optional[str]:
    """
    Decodifica URL do Google News usando o endpoint batchexecute.

    Funciona em 2 passos:
    1. GET /articles/<id> pra extrair signature + timestamp do HTML
    2. POST /batchexecute com o payload garturlreq pra obter URL real

    Esse e o unico metodo confiavel desde julho/2024, quando o Google
    mudou pra IDs opacos (AU_yqL...) que nao contem a URL real no base64.

    Retorna None em caso de qualquer erro (403, parsing, timeout etc).
    """
    if not HAS_HTML or not gn_art_id:
        return None

    try:
        r = requests.get(
            f"https://news.google.com/rss/articles/{gn_art_id}",
            headers={"User-Agent": _GOOGLE_UA},
            timeout=8,
        )
        if r.status_code != 200:
            return None
        sig_match = re.search(r'data-n-a-sg="([^"]+)"', r.text)
        ts_match = re.search(r'data-n-a-ts="([^"]+)"', r.text)
        if not sig_match or not ts_match:
            return None
        signature = sig_match.group(1)
        timestamp = ts_match.group(1)
    except Exception:
        return None

    try:
        from urllib.parse import quote
        articles_req = [
            "Fbv4je",
            f'["garturlreq",[["X","X",["X","X"],null,null,1,1,'
            f'"US:en",null,1,null,null,null,null,null,0,1],'
            f'"X","X",1,[1,1,1],1,1,null,0,0,null,0],'
            f'"{gn_art_id}",{timestamp},"{signature}"]'
        ]
        payload = "f.req=" + quote(json.dumps([[articles_req]]))
        r = requests.post(
            "https://news.google.com/_/DotsSplashUi/data/batchexecute",
            headers={
                "Content-Type": "application/x-www-form-urlencoded;charset=UTF-8",
                "User-Agent": _GOOGLE_UA,
            },
            data=payload,
            timeout=8,
        )
        if r.status_code != 200:
            return None
        parts = r.text.split("\n\n", 1)
        if len(parts) < 2:
            return None
        outer = json.loads(parts[1])
        for item in outer:
            if isinstance(item, list) and len(item) > 2 and item[2]:
                try:
                    inner = json.loads(item[2])
                    if (isinstance(inner, list) and len(inner) >= 2
                            and isinstance(inner[1], str)
                            and inner[1].startswith("http")):
                        return inner[1]
                except Exception:
                    continue
        return None
    except Exception:
        return None


def _resolve_redirect(url: str, max_hops: int = 3) -> Optional[str]:
    """
    Tenta resolver redirect:
    - Para Google News: usa batchexecute decoder (necessario desde 2024)
    - Para outras URLs: HEAD com follow_redirects (resolve a maioria)

    Retorna a URL final ou None em caso de erro/timeout.
    """
    if not HAS_HTML:
        return None
    if url in _REDIRECT_CACHE:
        return _REDIRECT_CACHE[url]

    final_url = None

    if 'news.google.com' in url:
        m = re.search(r'/articles/([^?/]+)', url)
        if m:
            gn_art_id = m.group(1)
            decoded = _decode_google_news_via_batchexecute(gn_art_id)
            if decoded:
                final_url = decoded
        _REDIRECT_CACHE[url] = final_url
        return final_url

    try:
        r = requests.head(url, headers={"User-Agent": USER_AGENT},
                          allow_redirects=True, timeout=8)
        if r.url and r.url != url:
            final_url = r.url
    except Exception:
        pass

    _REDIRECT_CACHE[url] = final_url
    return final_url


def clean_url(url: str) -> str:
    """
    Limpa a URL pra exibicao (essa e a URL salva no JSON e exibida no app).

    - Folha redir: extrai URL real apos '/rss091/*'
    - UOL: remove query string em paginas .htm
    - Google News: tenta resolver redirect HTTP pra extrair URL real
    - Outras: retorna sem trailing slash
    """
    if not url:
        return ""

    if '/rss091/*' in url:
        parts = url.split('/rss091/*', 1)
        if len(parts) == 2 and parts[1].startswith('http'):
            url = parts[1]

    if 'economia.uol.com.br' in url and '.htm' in url:
        url = url.split('?')[0]

    if 'news.google.com' in url:
        if 'url=' in url:
            try:
                from urllib.parse import urlparse, parse_qs
                q = parse_qs(urlparse(url).query)
                if 'url' in q:
                    return q['url'][0].rstrip('/')
            except Exception:
                pass
        resolved = _resolve_redirect(url)
        if resolved and 'news.google.com' not in resolved:
            url = resolved

    return url.rstrip('/')


def dedup_key(url: str) -> str:
    """Chave usada apenas para deduplicacao."""
    cleaned = clean_url(url)
    if not cleaned:
        return ""
    if '?' in cleaned:
        from urllib.parse import urlparse, parse_qsl, urlencode, urlunparse
        try:
            parsed = urlparse(cleaned)
            q = [(k, v) for k, v in parse_qsl(parsed.query)
                 if not k.startswith('utm_') and k not in ('gclid', 'fbclid', '_ga')]
            cleaned = urlunparse(parsed._replace(query=urlencode(q)))
            cleaned = cleaned.rstrip('?').rstrip('/')
        except Exception:
            pass
    return cleaned


# Backwards-compat alias
normalize_url = dedup_key


# O Google News anexa " - Veiculo" a todo titulo. Na coleta o nome exato vem
# no <source> do RSS, entao o corte e preciso. Esta lista serve para os itens
# que ja estavam na base antes da limpeza existir (e de rede, caso o <source>
# falte): so corta se o sufixo for um veiculo conhecido, porque um titulo ja
# limpo pode terminar legitimamente em " - sessao de 24/9" e nao pode perder
# esse pedaco a cada run.
_VEICULOS_GN = {normalize(v) for v in (
    "G1", "O Globo", "Globo", "Extra online", "Valor Econômico", "Valor",
    "Pipeline Valor", "Folha de S.Paulo", "Folha", "UOL", "Estadão", "Exame",
    "Veja", "Veja Saúde", "Assine Abril", "Época Negócios", "Brazil Journal",
    "NeoFeed", "InfoMoney", "Money Times", "Seu Dinheiro", "CNN Brasil",
    "Forbes Brasil", "Forbes", "Bloomberg Línea Brasil", "Bloomberg Línea",
    "Bloomberg", "Reuters", "CNBC", "Times Brasil", "Poder360", "R7",
    "Mercado&Consumo", "E-Commerce Brasil", "Meio e Mensagem", "PEGN",
    "Diário do Comércio", "Panorama Farmacêutico", "Guia da Farmácia",
    "Jornal Correio", "iProUP", "Ámbito", "Ámbito Financiero",
    "El Economista", "El Financiero", "ICTQ",
    "ICTQ – Instituto de Ciência, Tecnologia e Qualidade")}

_SUFIXO_GN_RE = re.compile(r"^(.{15,}?)\s+[-–—|]\s+([^-–—|]{1,60})$")
_SUFIXO_FOLHA_RE = re.compile(r"(?<=.{15})\s+-\s+\d{2}/\d{2}/\d{4}\s+-\s+[^-–—|]{1,40}$")
_SUFIXO_DOMINIO_RE = re.compile(r"^[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{2,}$", re.I)


def strip_gn_venue(title: str, venue: str = "") -> str:
    """Tira o " - Veiculo" que o Google News poe no fim do titulo.

    venue: nome que veio no <source> do item. Sem ele, so corta sufixo que
    seja dominio (" - estadao.com.br") ou veiculo da lista acima.
    """
    t = (title or "").strip()
    venue = (venue or "").strip()
    # Pelo <source>, comparando o texto inteiro: o nome pode ter "|"
    # ("Times Brasil | CNBC"), que o regex abaixo trataria como separador.
    if venue:
        for sep in (" - ", " – ", " — ", " | "):
            if t.endswith(sep + venue) and len(t) - len(sep + venue) >= 15:
                t = t[:-len(sep + venue)].rstrip()
                break
    # Ate 3 voltas: ha sufixo duplo ("... - Bloomberg Línea Brasil - Bloomberg
    # Línea Brasil") e composto ("... - Times Brasil | CNBC").
    for _ in range(3):
        m = _SUFIXO_GN_RE.match(t)
        if not m:
            break
        sufixo = m.group(2).strip()
        if not (_SUFIXO_DOMINIO_RE.match(sufixo) or normalize(sufixo) in _VEICULOS_GN):
            break
        t = m.group(1).strip()
    # A Folha poe data e editoria no titulo da pagina, que o Google News
    # repete: "Manchete - 30/09/2026 - Equilíbrio e Saúde".
    t = _SUFIXO_FOLHA_RE.sub("", t)
    return t


def normalize_title_for_dedup(title: str) -> str:
    """Normaliza titulo para deduplicacao cross-source.

    Remove sufixos de veiculo no formato " - Veículo" pra que a mesma materia
    venha de fontes diferentes (RSS nativo + Google News) seja deduplicada.
    Sufixos compostos vem PRIMEIRO no regex (forbes brasil antes de forbes).
    """
    # O Google News rotula o veiculo ora pelo nome (" - iProUP"), ora pelo
    # dominio (" - iproup.com"). O nome ja e tratado pela lista abaixo; o
    # dominio sai aqui, ANTES de normalizar, enquanto o ponto ainda o
    # identifica. Sem isso a mesma materia do iProUP entrou duas vezes. Exige
    # TLD com letras, para nao comer um titulo terminado em " - 3.400".
    t = re.sub(r"\s+-\s+[a-z0-9-]+(?:\.[a-z]{2,})+\s*$", "", title or "", flags=re.I)
    t = normalize(t)
    t = re.sub(r"[^\w\s]", " ", t)
    t = re.sub(r"\s+", " ", t).strip()
    venues_pattern = (
        r"forbes brasil|bloomberg linea brasil|bloomberg linea|"
        r"brazil journal|epoca negocios|folha de s paulo|folha de sao paulo|"
        r"valor economico|o globo|cnn brasil|estadao blue studio|"
        r"el economista|el financiero|"
        r"estadao|folha|valor|globo|veja|exame|"
        r"reuters|bloomberg|cnbc|forbes|ft|wsj|"
        r"neofeed|infomoney|poder360|jota|iproup|ambito|uol|"
        # Sem estes, a mesma materia vinda do feed direto e do Google News
        # ("... - Mercado&Consumo") nao seria reconhecida como duplicata.
        r"mercado consumo|e commerce brasil|ecommercebrasil com br|"
        r"panorama farmaceutico|panoramafarmaceutico com br|"
        r"pipelinevalor|pipeline|"
        r"o globo|o globo brasil"
    )
    for _ in range(3):
        new_t = re.sub(rf"\s+({venues_pattern})$", "", t)
        if new_t == t:
            break
        t = new_t
    return t.strip()


def is_junk_title(title: str) -> bool:
    """Rejeita titulos muito curtos ou genericos."""
    t = (title or "").strip().lower()
    if len(t) < 15:
        return True
    t_clean = re.sub(r"[^\w\s]", "", t).strip()
    return t_clean in JUNK_TITLES


# Heuristica leve de deteccao de ingles
_EN_INDICATORS = [
    r"\bthe\b", r"\band\b", r"\bof\b", r"\bto\b", r"\bin\b", r"\bfor\b",
    r"\bwith\b", r"\bfrom\b", r"\bthis\b", r"\bthat\b", r"\bthese\b",
    r"\bafter\b", r"\bbefore\b", r"\bhas\b", r"\bhave\b", r"\bwill\b",
    r"\bsays\b", r"\breports\b", r"\bamid\b", r"\bdespite\b",
    r"\bcompany\b", r"\bcompanies\b", r"\bsaid\b",
]
_EN_RE = re.compile("|".join(_EN_INDICATORS), re.IGNORECASE)

_PT_INDICATORS = [
    r"\bde\b", r"\bda\b", r"\bdo\b", r"\bno\b", r"\bna\b", r"\bdos\b",
    r"\bdas\b", r"\bnos\b", r"\bnas\b", r"\bque\b", r"\bcom\b",
    r"\bpara\b", r"\bpor\b", r"\bmas\b", r"\bseu\b", r"\bsua\b",
    r"\bos\b", r"\bas\b", r"\bum\b", r"\buma\b",
]
_PT_RE = re.compile("|".join(_PT_INDICATORS), re.IGNORECASE)


def is_english(text: str) -> bool:
    if not text:
        return False
    en_hits = len(_EN_RE.findall(text))
    pt_hits = len(_PT_RE.findall(text))
    return en_hits >= 3 and en_hits > pt_hits


def load_seen() -> set:
    if SEEN_DB.exists():
        try:
            return set(json.loads(SEEN_DB.read_text()))
        except Exception:
            return set()
    return set()


def save_seen(urls: set) -> None:
    SEEN_DB.write_text(json.dumps(list(urls), ensure_ascii=False))


# ============================================================
# Matching
# ============================================================

def _alias_matches(alias_re, scope_text: str,
                   requires_any_re: Optional[list],
                   requires_none_re: Optional[list],
                   full_text: str) -> bool:
    if not alias_re.search(scope_text):
        return False
    if requires_any_re and not any(req.search(full_text) for req in requires_any_re):
        return False
    if requires_none_re and any(ban.search(full_text) for ban in requires_none_re):
        return False
    return True


def _search_rule(scope_text: str, rule: dict, context_text: str) -> bool:
    """Aplica alias + requisitos dentro de um contexto controlado."""
    return _alias_matches(
        alias_re=rule["_alias_re"],
        scope_text=scope_text,
        requires_any_re=rule.get("_requires_any_re"),
        requires_none_re=rule.get("_requires_none_re"),
        full_text=context_text,
    )


# Nomes de veiculo que contem keyword ou termo de gate. O Google News anexa
# " - Veiculo" ao titulo e repete o nome no resumo, entao o nome do veiculo
# entra no texto pontuado de TODA materia dele:
# - "E-Commerce Brasil" casa o alias "e-commerce" e ainda satisfaz o gate dele
#   ("brasil"). No primeiro run com a fonte, ate a pagina de banner do site
#   entrou com score 20, e uma materia sem relacao com varejo tambem entraria.
# - "Mercado&Consumo" satisfaz o gate de "e-commerce" com "mercado", entao
#   qualquer mencao de passagem a e-commerce virava score 20.
# Removidos so do texto PONTUADO; o titulo exibido nao muda. O "&" e
# obrigatorio no padrao do Mercado&Consumo para nao apagar "mercado consumo"
# em prosa, e o \b depois de "brasil" preserva "e-commerce brasileiro".
_VEICULO_NO_TEXTO_RE = re.compile(
    r"e-?commerce\s+brasil\b|ecommercebrasil(?:\.com\.br)?"
    r"|mercado\s*&\s*consumo|mercadoeconsumo(?:\.com\.br)?"
    r"|panorama\s+farmaceutico\b|panoramafarmaceutico(?:\.com\.br)?"
)


def _sem_veiculo(texto_n: str) -> str:
    return _VEICULO_NO_TEXTO_RE.sub(" ", texto_n)


def score_article(a: Article) -> None:
    """
    Score determinístico por setor.

    Mudanças principais:
    - Separa title, lead e body para reduzir falso positivo vindo de RSS longo.
    - Economia ignora body. O setor só entra se o termo aparecer no título
      ou nos primeiros LEAD_CHARS caracteres do summary.
    - Body só conta para aliases inequívocos (_body_eligible), evitando
      falso positivo por menção incidental no corpo de textos longos.
    - Salva matches detalhados para auditoria e ajustes futuros.
    """
    a.matched_sectors = []
    a.matched_aliases = []
    a.matches = []
    a.score = 0.0

    title_n = _sem_veiculo(normalize(a.title))
    summary_n = _sem_veiculo(normalize(a.summary or ""))
    lead_n = summary_n[:LEAD_CHARS]
    body_n = summary_n[LEAD_CHARS:LEAD_CHARS + BODY_CHARS]

    # normalize() atua caractere a caractere, entao concatenar as partes ja
    # normalizadas equivale a normalizar a concatenacao.
    full_n = f"{title_n} {summary_n}"
    economy_context_n = f"{title_n} {summary_n[:LEAD_CHARS]}"

    matched_aliases = set()
    matched_sectors = []
    matches = []
    total_score = 0.0

    article_is_english = is_english(f"{a.title} {a.summary}")

    for sector_name, rules in SECTORS.items():
        if article_is_english and sector_name in BR_ONLY_SECTORS:
            continue

        sector_score = 0.0
        sector_has_match = False
        context_n = economy_context_n if sector_name in ECONOMY_SECTORS else full_n

        for rule in rules:
            if _search_rule(title_n, rule, context_n):
                sector_score += 20
                sector_has_match = True
                matched_aliases.add(rule["alias"])
                matches.append({
                    "sector": sector_name,
                    "alias": rule["alias"],
                    "field": "title",
                    "score": 20,
                    "topic": rule.get("topic"),
                })
                continue

            if _search_rule(lead_n, rule, context_n):
                sector_score += 8
                sector_has_match = True
                matched_aliases.add(rule["alias"])
                matches.append({
                    "sector": sector_name,
                    "alias": rule["alias"],
                    "field": "lead",
                    "score": 8,
                    "topic": rule.get("topic"),
                })
                continue

            if (sector_name not in ECONOMY_SECTORS and rule.get("_body_eligible")
                    and _search_rule(body_n, rule, context_n)):
                sector_score += 2
                sector_has_match = True
                matched_aliases.add(rule["alias"])
                matches.append({
                    "sector": sector_name,
                    "alias": rule["alias"],
                    "field": "body",
                    "score": 2,
                    "topic": rule.get("topic"),
                })

        if sector_has_match:
            matched_sectors.append(sector_name)
            total_score += sector_score

    a.matched_sectors = matched_sectors
    a.matched_aliases = sorted(matched_aliases)
    a.matches = matches
    a.score = total_score


# ============================================================
# Ranking e agrupamento por historia
# ============================================================
# O score dos setores decide o que ENTRA na base. Ele e ruim para ORDENAR:
# soma aliases, entao "Anvisa aprova 20 novos medicamentos" (canetas +
# semaglutida + tirzepatida + ozempic) chega a 104 e "Fundo do crediario da
# Casas Bahia entra em liquidacao" fica com 20. No backtest contra os
# clippings enviados (8 dias, 88 escolhas, ~99 historias por manha) so 26%
# das escolhas apareciam no top 15 por score.
#
# "rank" (0-100) e uma regressao logistica pequena, com pesos fixos ajustados
# nesse backtest e arredondados. Sinais, em ordem de peso: titulo pergunta
# (-), empresa coberta ou concorrente no titulo (+), algum alias no titulo
# (+), score dos setores em log (+, retorno decrescente), fonte fraca (-),
# giro de mercado (-), idade (-), politica eleitoral (-), saude explicativa
# (-). Deterministico, sem IA.
def _load_ranking_terms():
    try:
        with open(KEYWORDS_FILE, "r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
    except Exception:
        return {}
    return data.get("ranking", {}) or {}


def _terms_re(terms):
    terms = sorted({normalize(t) for t in (terms or []) if t}, key=len, reverse=True)
    if not terms:
        return re.compile(r"(?!x)x")
    return re.compile("|".join(rf"(?<!\w){re.escape(t)}(?!\w)" for t in terms))


_RANKING = _load_ranking_terms()
_RANK_COBERTURA_RE = _terms_re(_RANKING.get("cobertura"))
_RANK_CONCORRENTE_RE = _terms_re(_RANKING.get("concorrentes"))
_RANK_FONTES_FRACAS = {d.lower() for d in (_RANKING.get("fontes_fracas") or [])}
_RANK_TEMAS_RE = _terms_re(_RANKING.get("temas_prioritarios"))
_RANK_POLITICA_RE = re.compile(
    r"\b(lula|bolsonaro|flavio|eleic\w*|debate|candidat\w*|datafolha|quaest|"
    r"campanha|reeleit\w*|segundo turno|stf)\b")
_RANK_EXPLICATIVO_RE = re.compile(
    r"\b(estudo|cientistas|pesquisadores|sintomas?|efeitos? colaterais|"
    r"doencas?|diabetes|cancer|alzheimer|como funciona|entenda|saiba|veja|"
    r"o que e|o que sao|tire duvidas|study|trial)\b")
_RANK_MERCADO_RE = re.compile(
    r"\b(ibovespa|stock market|wall street|premarket|dolar hoje|juros futuros|"
    r"bolsa hoje|fechamento do mercado|manha no mercado|agenda do dia)\b")

# Pesos (logit). Intercepto calibrado para ~12% de base de selecao.
_RANK_W = {
    "intercepto": -4.3,
    "log_score": 0.55,
    "alias_no_titulo": 0.9,
    "cobertura_no_titulo": 1.0,
    "concorrente_no_titulo": 1.0,
    "politica": -0.5,
    "explicativo": -0.5,
    "mercado": -0.8,
    "pergunta": -1.0,
    "fonte_fraca": -1.0,
    # Fora do backtest: peso manual para temas que o usuario pediu para
    # monitorar (ranking.temas_prioritarios no keywords.yaml).
    "tema_prioritario": 1.5,
    "idade_dia": -0.5,
}


def rank_article(a_dict: dict, now: Optional[datetime] = None) -> int:
    """Relevancia 0-100 para ordenar e sugerir. Nao afeta o que entra."""
    now = now or datetime.now(timezone.utc)
    title_n = normalize(a_dict.get("title", ""))
    score = max(float(a_dict.get("score", 0) or 0), 1.0)
    matches = a_dict.get("matches") or []
    dom = _domain_of(a_dict.get("url", ""))
    idade = 0.0
    if a_dict.get("published"):
        try:
            idade = max(0.0, (now - datetime.fromisoformat(a_dict["published"])).total_seconds() / 86400)
        except Exception:
            pass
    # Empresa no titulo so conta se o proprio matching de setor validou o
    # termo no titulo (com requires_any/none). Sem isso "Renner volta aos
    # palcos com tributo a Rick" ganhava o bonus de empresa coberta.
    aliases_titulo = [normalize(m.get("alias", "")) for m in matches if m.get("field") == "title"]

    def _validada(rx):
        return any(any(t in al or al in t for al in aliases_titulo)
                   for t in (m.group(0) for m in rx.finditer(title_n)))

    w = _RANK_W
    z = (w["intercepto"]
         + w["log_score"] * math.log(score)
         + w["alias_no_titulo"] * any(m.get("field") == "title" for m in matches)
         + w["cobertura_no_titulo"] * _validada(_RANK_COBERTURA_RE)
         + w["concorrente_no_titulo"] * _validada(_RANK_CONCORRENTE_RE)
         + w["tema_prioritario"] * _validada(_RANK_TEMAS_RE)
         + w["politica"] * bool(_RANK_POLITICA_RE.search(title_n))
         + w["explicativo"] * bool(_RANK_EXPLICATIVO_RE.search(title_n))
         + w["mercado"] * bool(_RANK_MERCADO_RE.search(title_n))
         + w["pergunta"] * ("?" in a_dict.get("title", ""))
         + w["fonte_fraca"] * any(dom == d or dom.endswith("." + d) for d in _RANK_FONTES_FRACAS)
         + w["idade_dia"] * min(idade, 3.0))
    return int(round(100 / (1 + math.exp(-z))))


_STORY_STOP = set(
    "de da do das dos em no na nos nas para por com sem que um uma o a os as e "
    "ou ao aos apos sobre diz como mais seu sua ate entre the of to in for and "
    "on is as at by with from its el la los las del su".split())


def _story_tokens(title: str) -> set:
    t = normalize(strip_gn_venue(title or ""))
    return {w for w in re.findall(r"[a-z0-9&]+", t) if len(w) > 2 and w not in _STORY_STOP}


def assign_stories(articles: List[dict], limiar: float = 0.45,
                   janela_h: float = 48) -> None:
    """Marca com o mesmo "story" as materias que contam a mesma noticia.

    Similaridade de Jaccard entre as palavras do titulo, so entre materias
    publicadas a ate 48h uma da outra. No backtest, a mesma aprovacao da
    Anvisa vinha em 4 versoes no topo e a compra da Instacart em 3. O PWA
    mostra a mais relevante e guarda as outras como fontes alternativas.
    """
    toks = [_story_tokens(a.get("title", "")) for a in articles]
    # Titulo de formula ("X reverte lucro e registra prejuizo de R$ N
    # milhoes no 3o trimestre") passa no Jaccard com empresas diferentes.
    # Empresa diferente ou numero diferente no titulo = historia diferente.
    empresas, numeros = [], []
    for a in articles:
        t = normalize(a.get("title", ""))
        empresas.append({m.group(0) for r in (_RANK_COBERTURA_RE, _RANK_CONCORRENTE_RE)
                         for m in r.finditer(t)})
        numeros.append(set(re.findall(r"\d+(?:[.,]\d+)?", t)))
    ts = []
    for a in articles:
        try:
            ts.append(datetime.fromisoformat(a["published"]).timestamp() if a.get("published") else None)
        except Exception:
            ts.append(None)
    pai = list(range(len(articles)))

    def raiz(i):
        while pai[i] != i:
            pai[i] = pai[pai[i]]
            i = pai[i]
        return i

    for i in range(len(articles)):
        if not toks[i]:
            continue
        for j in range(i):
            if not toks[j]:
                continue
            if ts[i] and ts[j] and abs(ts[i] - ts[j]) > janela_h * 3600:
                continue
            if empresas[i] and empresas[j] and not (empresas[i] & empresas[j]):
                continue
            if numeros[i] and numeros[j] and not (numeros[i] & numeros[j]):
                continue
            inter = len(toks[i] & toks[j])
            if inter and inter / len(toks[i] | toks[j]) >= limiar:
                pai[raiz(i)] = raiz(j)
    grupos = {}
    for i, a in enumerate(articles):
        grupos.setdefault(raiz(i), []).append(a)
    for membros in grupos.values():
        # id estavel: a URL mais antiga do grupo, para nao mudar a cada run
        ancora = min(membros, key=lambda a: (a.get("published") or "", a.get("url", "")))
        sid = hashlib.sha1(ancora.get("url", "").encode()).hexdigest()[:10]
        for a in membros:
            a["story"] = sid


# ============================================================
# Topic caps
# ============================================================

def _parse_published_for_sort(a_dict: dict) -> float:
    try:
        published = a_dict.get("published")
        if not published:
            return 0.0
        return datetime.fromisoformat(published).timestamp()
    except Exception:
        return 0.0


def _article_topic_ids(a_dict: dict) -> List[str]:
    topics = []
    for m in a_dict.get("matches", []) or []:
        topic = m.get("topic")
        if topic and topic not in topics:
            topics.append(topic)
    return topics


def _bypass_topic_cap(a_dict: dict) -> bool:
    title_n = normalize(a_dict.get("title", ""))
    return bool(_TOPIC_CAP_BYPASS_RE.search(title_n))


def apply_topic_caps(articles: List[dict]) -> List[dict]:
    """
    Limita excesso de matérias de tópicos recorrentes.

    Regras:
    - Preserva matérias sem tópico.
    - Preserva matérias que citam empresa coberta no título.
    - Para artigos com tópico, mantém os de maior score e mais recentes.
    """
    if not TOPIC_CAPS:
        return articles

    # Relevancia primeiro (rank, quando ja calculado), score como desempate.
    ordered = sorted(
        articles,
        key=lambda x: (x.get("rank", 0), x.get("score", 0), _parse_published_for_sort(x)),
        reverse=True,
    )

    topic_counts = {topic: 0 for topic in TOPIC_CAPS}
    # Historias ja contadas por topico: outra versao da mesma noticia fica
    # sem gastar vaga (assign_stories roda antes dos caps).
    historias = {topic: set() for topic in TOPIC_CAPS}
    kept = []

    for a in ordered:
        topics = [t for t in _article_topic_ids(a) if t in TOPIC_CAPS]

        if not topics:
            kept.append(a)
            continue

        if _bypass_topic_cap(a):
            kept.append(a)
            continue

        title_n = normalize(a.get("title", ""))
        if any(t in _TOPIC_BYPASS_POR_TOPICO and _TOPIC_BYPASS_POR_TOPICO[t].search(title_n)
               for t in topics):
            kept.append(a)
            continue

        sid = a.get("story")
        if sid and any(sid in historias[t] for t in topics):
            kept.append(a)
            continue

        if all(topic_counts[t] >= TOPIC_CAPS[t] for t in topics):
            continue

        kept.append(a)
        for t in topics:
            topic_counts[t] += 1
            if sid:
                historias[t].add(sid)

    return kept


# ============================================================
# Fetching
# ============================================================

def parse_entry(entry, source: str) -> Optional[Article]:
    try:
        title = (entry.get("title") or "").strip()
        if "news.google.com" in source:
            venue = (entry.get("source") or {}).get("title") or ""
            title = strip_gn_venue(title, venue)
        url = (entry.get("link") or "").strip()
        url = clean_url(url)
        if is_blocked_url(url):
            return None
        # Allowlist: descarta fontes fora dos veiculos confiaveis (jornais
        # regionais, blogs, FMs, redes sociais). URL ja foi resolvida pela
        # clean_url, entao aqui checamos o dominio real da materia.
        if not is_trusted_source(url):
            return None
        raw_summary = entry.get("summary") or entry.get("description") or ""
        summary = re.sub(r"<[^>]+>", " ", raw_summary)
        summary = re.sub(r"\s+", " ", summary).strip()

        published = None
        for key in ("published_parsed", "updated_parsed"):
            tp = entry.get(key)
            if tp:
                published = datetime(*tp[:6], tzinfo=timezone.utc)
                break

        if not title or not url:
            return None
        if is_junk_title(title):
            return None
        return Article(title=title, summary=summary, url=url,
                       published=published, source=source)
    except Exception:
        return None


def fetch_rss(url: str) -> List[Article]:
    try:
        d = feedparser.parse(url, agent=USER_AGENT,
                             request_headers={'Cache-Control': 'no-cache'})
        if not d.entries:
            return []
        return [a for a in (parse_entry(e, url) for e in d.entries) if a]
    except Exception as e:
        print(f"  [feed fail] {url}: {e}", file=sys.stderr)
        return []


def fetch_all_feeds(feed_list: List[str]) -> List[tuple]:
    """
    Busca todos os feeds em paralelo e devolve [(url, artigos), ...] NA ORDEM
    da feed_list, nao na ordem de chegada.

    A ordem importa e nao e cosmetica: dedup_articles resolve duplicata pelo
    PRIMEIRO que aparece (`if nu not in by_url`). Devolver na ordem de
    conclusao faria a materia sobrevivente variar conforme a latencia da rede,
    ou seja, o mesmo conjunto de feeds geraria JSONs diferentes a cada run.
    ThreadPoolExecutor.map preserva a ordem de submissao, entao o resultado
    continua deterministico.
    """
    if not feed_list:
        return []
    workers = min(FEED_WORKERS, len(feed_list))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(zip(feed_list, pool.map(fetch_rss, feed_list)))


def fetch_html_fallback(url: str) -> List[Article]:
    if not HAS_HTML:
        return []
    try:
        r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=FEED_TIMEOUT)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "html.parser")
        articles = []
        candidates = soup.select(
            "div.feed-post-body, article, div.bastian-feed-item, "
            "div[class*='feed-post'], div[class*='materia']"
        )
        seen_urls = set()
        for c in candidates:
            link_tag = c.find("a", href=True)
            if not link_tag:
                continue
            href = link_tag["href"]
            if not href.startswith("http"):
                continue
            if href in seen_urls:
                continue
            seen_urls.add(href)

            title_tag = c.find(["h2", "h3"]) or link_tag
            title = title_tag.get_text(" ", strip=True)
            summary_tag = c.find(class_=re.compile(r"(summary|resumo|subtitulo|deck)"))
            summary = summary_tag.get_text(" ", strip=True) if summary_tag else ""

            if title and len(title) > 15 and not is_junk_title(title):
                cleaned_href = clean_url(href)
                if is_blocked_url(cleaned_href):
                    continue
                # Allowlist tambem no fallback HTML.
                if not is_trusted_source(cleaned_href):
                    continue
                articles.append(Article(
                    title=title, summary=summary, url=cleaned_href,
                    published=None, source=url,
                ))
        return articles
    except Exception as e:
        print(f"  [html fail] {url}: {e}", file=sys.stderr)
        return []


def dedup_articles(articles: List[Article]) -> List[Article]:
    by_url = {}
    for a in articles:
        nu = dedup_key(a.url)
        if nu and nu not in by_url:
            by_url[nu] = a
    articles = list(by_url.values())

    by_title = {}
    for a in articles:
        key = normalize_title_for_dedup(a.title)
        if not key:
            continue
        if key in by_title:
            existing = by_title[key]
            existing_is_gn = 'news.google.com' in existing.url
            new_is_gn = 'news.google.com' in a.url
            if existing_is_gn and not new_is_gn:
                by_title[key] = a
            elif not existing_is_gn and new_is_gn:
                pass
            elif a.published and (not existing.published or a.published > existing.published):
                by_title[key] = a
        else:
            by_title[key] = a
    return list(by_title.values())


# ============================================================
# Rendering
# ============================================================

def render_markdown(articles: List[Article]) -> str:
    today = datetime.now().strftime("%d/%m/%Y")
    out = [f"# Clipping - {today}\n"]
    out.append(f"_{len(articles)} noticias relevantes pra cobertura_\n")

    if not articles:
        out.append("\n_Nenhuma materia relevante no periodo._")
        return "\n".join(out)

    grouped = {}
    for a in articles:
        key = a.matched_sectors[0] if a.matched_sectors else "OUTROS"
        grouped.setdefault(key, []).append(a)

    for key in sorted(grouped.keys()):
        out.append(f"\n## {key}  _({len(grouped[key])})_\n")
        for a in grouped[key]:
            other_sectors = [s for s in a.matched_sectors if s != key]
            tags = ""
            if other_sectors:
                tags += " " + " ".join(f"_#{s}_" for s in other_sectors)
            date = a.published.astimezone().strftime("%d/%m %Hh%M") if a.published else ""
            summary_excerpt = a.summary[:220] + ("..." if len(a.summary) > 220 else "")
            out.append(f"- **[{a.title}]({a.url})**{tags}")
            if date or summary_excerpt:
                out.append(f"  _{date}_ - {summary_excerpt}")

    out.append(f"\n---\n_Gerado em {datetime.now().strftime('%H:%M')}_")
    return "\n".join(out)


def render_json(articles: List[Article]) -> str:
    return json.dumps([a.to_json() for a in articles], ensure_ascii=False, indent=2)


# ============================================================
# Run
# ============================================================

def run(since_hours: int, output_format: str, min_score: float,
        dry_run: bool, include_seen: bool) -> str:
    seen = set() if include_seen else load_seen()
    articles: List[Article] = []

    if dry_run:
        mocks = [
            ("Renner reporta alta de 8% nas vendas mesmas lojas do 3T",
             "Lojas Renner registrou crescimento de 8%..."),
            ("Natura avanca em plano de fusao",
             "A Natura &Co anunciou nova etapa..."),
        ]
        for t, s in mocks:
            articles.append(Article(title=t, summary=s, url=f"https://mock/{hash(t)}",
                                    published=datetime.now(timezone.utc), source="mock"))
    else:
        print(f"Buscando {len(FEED_URLS)} feeds principais "
              f"({FEED_WORKERS} em paralelo)...", file=sys.stderr)
        got_any_rss = False
        for url, items in fetch_all_feeds(FEED_URLS):
            if items:
                got_any_rss = True
                print(f"  OK {url}: {len(items)} itens", file=sys.stderr)
                articles.extend(items)

        if not got_any_rss and HAS_HTML:
            print("Nenhum RSS funcionou. Tentando fallback HTML...", file=sys.stderr)
            for url in HTML_FALLBACK_PAGES:
                items = fetch_html_fallback(url)
                if items:
                    print(f"  OK {url}: {len(items)} itens", file=sys.stderr)
                    articles.extend(items)

    articles = dedup_articles(articles)

    for a in articles:
        score_article(a)

    cutoff = datetime.now(timezone.utc) - timedelta(hours=since_hours) if since_hours else None
    filtered = [
        a for a in articles
        if a.score >= min_score
        and (not cutoff or not a.published or a.published >= cutoff)
        and dedup_key(a.url) not in seen
    ]
    filtered.sort(key=lambda a: (-a.score, -(a.published.timestamp() if a.published else 0)))

    if not dry_run and not include_seen:
        save_seen(seen | {dedup_key(a.url) for a in filtered})

    if output_format == "json":
        return render_json(filtered)
    return render_markdown(filtered)


def run_ci(output_path: str, since_hours: int = 48, keep_days: int = 7,
           rescore: bool = False, probe_experimental: bool = False) -> None:
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)

    existing: List[dict] = []
    if path.exists():
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            existing = data.get("articles", [])
        except Exception:
            existing = []

    # Limpa o " - Veiculo" dos itens do Google News que entraram antes de a
    # coleta passar a fazer isso. Idempotente: so corta veiculo conhecido.
    for a_dict in existing:
        if "news.google.com" in (a_dict.get("source") or ""):
            a_dict["title"] = strip_gn_venue(a_dict.get("title", ""))

    if rescore and existing:
        print(f"[rescore] Re-aplicando matching em {len(existing)} artigos...",
              file=sys.stderr)
        rescored = []
        dropped = 0
        for a_dict in existing:
            if is_junk_title(a_dict.get("title", "")):
                dropped += 1
                continue
            cleaned_existing_url = clean_url(a_dict.get("url", ""))
            if is_blocked_url(cleaned_existing_url):
                dropped += 1
                continue
            # Allowlist tambem no rescore, pra expurgar do JSON o que ja entrou
            # de fontes fora dos veiculos confiaveis.
            if not is_trusted_source(cleaned_existing_url):
                dropped += 1
                continue

            published = None
            if a_dict.get("published"):
                try:
                    published = datetime.fromisoformat(a_dict["published"])
                except Exception:
                    pass
            a = Article(
                title=a_dict.get("title", ""),
                summary=a_dict.get("summary", ""),
                url=cleaned_existing_url,
                published=published,
                source=a_dict.get("source", ""),
            )
            score_article(a)
            if a.score >= MIN_SCORE_KEEP:
                rescored.append(a.to_json())
            else:
                dropped += 1
        existing = rescored
        print(f"[rescore] {len(rescored)} mantidos, {dropped} descartados",
              file=sys.stderr)

    existing_urls = {dedup_key(a.get("url", "")) for a in existing}
    existing_titles = {normalize_title_for_dedup(a.get("title", ""))
                       for a in existing if a.get("title")}

    feed_list = FEED_URLS[:]
    if probe_experimental:
        feed_list = feed_list + EXPERIMENTAL_FEEDS
        print(f"[probe] incluindo {len(EXPERIMENTAL_FEEDS)} feeds experimentais",
              file=sys.stderr)

    fetched: List[Article] = []
    print(f"Buscando {len(feed_list)} feeds ({FEED_WORKERS} em paralelo)...",
          file=sys.stderr)
    got_any_rss = False
    t_feeds = datetime.now(timezone.utc)
    for url, items in fetch_all_feeds(feed_list):
        if items:
            got_any_rss = True
            print(f"  OK RSS {url}: {len(items)} itens", file=sys.stderr)
            fetched.extend(items)
    print(f"[timing] feeds em {(datetime.now(timezone.utc) - t_feeds).total_seconds():.0f}s",
          file=sys.stderr)

    if not got_any_rss and HAS_HTML:
        print("Nenhum RSS. Tentando HTML fallback...", file=sys.stderr)
        for url in HTML_FALLBACK_PAGES:
            items = fetch_html_fallback(url)
            if items:
                print(f"  OK HTML {url}: {len(items)} itens", file=sys.stderr)
                fetched.extend(items)

    fetched = dedup_articles(fetched)

    # Funil por fonte: onde cada artigo cai entre a coleta e o JSON.
    # Existe porque uma fonte pode contribuir ZERO por semanas sem ninguem
    # notar: mercadoeconsumo.com.br tinha 0 artigos numa base de 772 enquanto
    # o log dizia "OK RSS .../mercadoeconsumo.com.br/feed/: 10 itens" em todo
    # run. O "OK RSS" so prova que a coleta funcionou; nao diz se algo entrou.
    funil = {}
    amostras = {}

    def _funil(dom, etapa, a=None, motivo=""):
        f = funil.setdefault(dom, {"coletados": 0, "ja_na_base": 0,
                                   "fora_janela": 0, "score_baixo": 0,
                                   "entraram": 0})
        f[etapa] += 1
        if a is not None:
            amostras.setdefault(dom, []).append((motivo, a.title))

    new_count = 0
    dup_count = 0
    cutoff_time = datetime.now(timezone.utc) - timedelta(hours=since_hours)
    for a in fetched:
        dom = _domain_of(a.url)
        _funil(dom, "coletados")
        nu = dedup_key(a.url)
        norm_title = normalize_title_for_dedup(a.title)

        if nu in existing_urls or (norm_title and norm_title in existing_titles):
            dup_count += 1
            _funil(dom, "ja_na_base")
            continue

        if a.published and a.published < cutoff_time:
            _funil(dom, "fora_janela", a, "publicado %s" % a.published.isoformat()[:16])
            continue

        score_article(a)
        if a.score >= MIN_SCORE_KEEP:
            existing.append(a.to_json())
            existing_urls.add(nu)
            if norm_title:
                existing_titles.add(norm_title)
            new_count += 1
            _funil(dom, "entraram")
        else:
            _funil(dom, "score_baixo", a, "score %g" % a.score)

    print("[funil] %-34s %5s %5s %5s %5s %5s" % (
        "fonte", "colet", "base", "velho", "<%d" % MIN_SCORE_KEEP, "entr"), file=sys.stderr)
    for dom, f in sorted(funil.items(), key=lambda kv: -kv[1]["coletados"]):
        print("[funil] %-34s %5d %5d %5d %5d %5d" % (
            dom[:34], f["coletados"], f["ja_na_base"], f["fora_janela"],
            f["score_baixo"], f["entraram"]), file=sys.stderr)
    # Amostra so das fontes que coletam mas nao contribuem nada: e ai que
    # mora o problema silencioso. Fontes grandes sempre tem descarte, e isso
    # e o filtro fazendo o trabalho dele.
    for dom, f in funil.items():
        if f["entraram"] == 0 and dom in amostras:
            print("[funil] %s: coletou %d, nada entrou. Amostra do descarte:"
                  % (dom, f["coletados"]), file=sys.stderr)
            for motivo, titulo in amostras[dom][:3]:
                print("[funil]     %-24s %s" % (motivo, titulo[:90]), file=sys.stderr)

    keep_cutoff = (datetime.now(timezone.utc) - timedelta(days=keep_days)).isoformat()
    merged = [a for a in existing if (not a.get("published")) or a["published"] >= keep_cutoff]
    # Rank e historias ANTES dos caps: o cap de bets escolhe por relevancia e
    # conta uma vaga por historia.
    agora = datetime.now(timezone.utc)
    for a in merged:
        a["rank"] = rank_article(a, agora)
    assign_stories(merged)
    merged = apply_topic_caps(merged)
    merged.sort(key=lambda a: (-a.get("score", 0), a.get("published") or ""), reverse=False)

    path.write_text(json.dumps({
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "count": len(merged),
        "new_this_run": new_count,
        "articles": merged,
    }, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"OK: {len(merged)} artigos no total ({new_count} novos, "
          f"{dup_count} duplicatas ignoradas) -> {output_path}",
          file=sys.stderr)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--since", type=int, default=24)
    p.add_argument("--format", choices=["markdown", "json"], default="markdown")
    p.add_argument("--min-score", type=float, default=1.0)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--include-seen", action="store_true")
    p.add_argument("--reset-seen", action="store_true")
    p.add_argument("--output-json", metavar="PATH")
    p.add_argument("--keep-days", type=int, default=7)
    p.add_argument("--rescore", action="store_true",
                   help="Re-aplica matching em todos os artigos existentes")
    p.add_argument("--probe-experimental", action="store_true",
                   help="Inclui feeds experimentais na busca")
    args = p.parse_args()

    if args.reset_seen:
        if SEEN_DB.exists():
            SEEN_DB.unlink()
        print("Historico zerado.", file=sys.stderr)
        return

    if args.output_json:
        run_ci(args.output_json, args.since, args.keep_days,
               args.rescore, args.probe_experimental)
        return

    print(run(args.since, args.format, args.min_score,
              args.dry_run, args.include_seen))


if __name__ == "__main__":
    main()
