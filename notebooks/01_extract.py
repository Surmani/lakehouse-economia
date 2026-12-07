# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Extração: API do Banco Mundial → landing (requisito 2)
# MAGIC
# MAGIC - **Fatia:** um indicador por execução (widget `indicador`, ex.: `NY.GDP.MKTP.KD.ZG`).
# MAGIC - **Recorte:** 20 países da América Latina, de `ano_inicio` a `ano_fim`, num pedido só (`country/ARG;BOL;...`).
# MAGIC - **Paginação:** a API devolve `[metadados, registros]`. Os metadados trazem `page`, `pages`, `total` e `lastupdated`.
# MAGIC   O notebook pede `per_page = 200` e percorre todas as páginas.
# MAGIC - **Pastas:** `/Volumes/economia/bronze/landing/worldbank/indicador=<id>/lastupdated=<data>/pagina_001.json`
# MAGIC - **Conferência contra a API:** a soma dos registros das páginas tem que ser igual ao `total` que a API informa, e
# MAGIC   igual a países × anos. Cada (país, ano) aparece uma vez só. Se algo não bater, o notebook falha.
# MAGIC - **Idempotência da landing:** a pasta leva o `lastupdated` da API. Se o Banco Mundial não publicou nada novo, a pasta
# MAGIC   já existe e nada é baixado. Se publicou, nasce uma pasta nova. Com `forcar = sim`, baixa de novo numa pasta irmã.

# COMMAND ----------

import json
import time

import requests

dbutils.widgets.text("indicador", "NY.GDP.MKTP.KD.ZG")
dbutils.widgets.text("ano_inicio", "2000")
dbutils.widgets.text("ano_fim", "2024")
dbutils.widgets.dropdown("forcar", "nao", ["nao", "sim"])

INDICADORES = {
    "NY.GDP.MKTP.KD.ZG": "Crescimento do PIB (% anual)",
    "FP.CPI.TOTL.ZG":    "Inflação, preços ao consumidor (% anual)",
    "SL.UEM.TOTL.ZS":    "Desemprego (% da força de trabalho)",
    "NY.GDP.PCAP.CD":    "PIB per capita (US$ correntes)",
}
PAISES = [
    "ARG", "BOL", "BRA", "CHL", "COL", "CRI", "CUB", "DOM", "ECU", "GTM",
    "HND", "HTI", "MEX", "NIC", "PAN", "PER", "PRY", "SLV", "URY", "VEN",
]
PER_PAGE = 200

indicador = dbutils.widgets.get("indicador").strip().upper()
ano_inicio = int(dbutils.widgets.get("ano_inicio"))
ano_fim = int(dbutils.widgets.get("ano_fim"))
forcar = dbutils.widgets.get("forcar") == "sim"

if indicador not in INDICADORES:
    raise ValueError(f"Indicador '{indicador}' não está no dicionário INDICADORES: {list(INDICADORES)}")

URL = f"https://api.worldbank.org/v2/country/{';'.join(PAISES)}/indicator/{indicador}"
LANDING = f"/Volumes/economia/bronze/landing/worldbank/indicador={indicador}"
esperado = len(PAISES) * (ano_fim - ano_inicio + 1)
print(indicador, INDICADORES[indicador], f"{ano_inicio}-{ano_fim}", f"esperado: {esperado}", LANDING, sep=" | ")

# COMMAND ----------

def pedir(pagina, tentativas=5):
    params = {"format": "json", "date": f"{ano_inicio}:{ano_fim}", "per_page": PER_PAGE, "page": pagina}
    for i in range(tentativas):
        try:
            r = requests.get(URL, params=params, timeout=(10, 120))  # 10 s para conectar, 120 s para responder
        except requests.exceptions.RequestException as e:
            print(f"  erro de rede ({type(e).__name__}), nova tentativa")
        else:
            if r.status_code == 200:
                resposta = r.json()
                # Erro da API vem com HTTP 200 e um objeto "message" no lugar dos dados
                if not (isinstance(resposta, list) and len(resposta) == 2):
                    raise ValueError(f"Resposta inesperada da API: {str(resposta)[:300]}")
                return resposta
            print(f"  HTTP {r.status_code}: {r.text[:200]}")
            if r.status_code not in (429, 500, 502, 503, 504):
                r.raise_for_status()
        time.sleep(2 ** i * 3)
    raise RuntimeError(f"API não respondeu depois de {tentativas} tentativas")


def existe(pasta):
    try:
        return len(dbutils.fs.ls(pasta)) > 0
    except Exception:
        return False

# COMMAND ----------

primeira = pedir(1)
meta = primeira[0]
lastupdated, total, paginas = meta["lastupdated"], int(meta["total"]), int(meta["pages"])
pasta = f"{LANDING}/lastupdated={lastupdated}"
print(f"API: total={total}, páginas={paginas}, lastupdated={lastupdated}")

if existe(pasta):
    if not forcar:
        print(f"Já existe {pasta}: o Banco Mundial não publicou versão nova. Nada a baixar.")
        dbutils.notebook.exit("sem novidade")
    # forcar = sim: baixa de novo numa pasta irmã, sem apagar o que a landing já tinha
    from datetime import datetime, timezone
    pasta += "_reextracao_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    print(f"forcar = sim: nova pasta {pasta}")

# COMMAND ----------

# Grava numa pasta temporária, fora do caminho que a Bronze lê, e só move para a landing depois da conferência.
# Assim uma extração que cai no meio não deixa pasta incompleta na landing.
tmp = f"/Volumes/economia/bronze/landing/_tmp/{indicador}_{lastupdated}"
dbutils.fs.rm(tmp, recurse=True)
dbutils.fs.mkdirs(tmp)
recebidos, chaves, conferencia = 0, set(), []

for p in range(1, paginas + 1):
    resposta = primeira if p == 1 else pedir(p)
    registros = resposta[1] or []

    for reg in registros:
        if reg["indicator"]["id"] != indicador:
            raise ValueError(f"Registro de outro indicador: {reg['indicator']['id']}")
        chaves.add((reg["countryiso3code"], reg["date"]))

    caminho = f"{tmp}/pagina_{p:03d}.json"
    # exatamente o que a API devolveu: [metadados, registros]
    dbutils.fs.put(caminho, json.dumps(resposta, ensure_ascii=False), overwrite=True)

    recebidos += len(registros)
    conferencia.append((p, len(registros), f"{pasta}/pagina_{p:03d}.json"))
    print(f"página {p}/{paginas}: {len(registros)} registros")
    time.sleep(0.5)

# COMMAND ----------

# MAGIC %md ### Conferência: landing contra a API

# COMMAND ----------

display(spark.createDataFrame(conferencia, "pagina int, registros int, arquivo string"))

resumo = [
    ("total informado pela API", total),
    ("registros recebidos (soma das páginas)", recebidos),
    ("(país, ano) distintos", len(chaves)),
    ("esperado: países × anos", esperado),
]
display(spark.createDataFrame(resumo, "medida string, valor long"))

assert recebidos == total == len(chaves) == esperado, f"Conferência falhou: {resumo}"

dbutils.fs.mv(tmp, pasta, recurse=True)
display(dbutils.fs.ls(pasta))
print(f"Landing confere com a API ✔ ({total} registros em {pasta})")