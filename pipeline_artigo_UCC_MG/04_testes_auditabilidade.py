# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Sobre este notebook
# ==============================================================================
# 04 – TESTES DE AUDITABILIDADE (resposta ao revisor 1)
# ==============================================================================
# Testa, com evidência, as propriedades que o artigo afirma ter. Tudo roda num
# schema isolado (dengue_mg_aud, widget "sufixo"), sem tocar nas tabelas do
# artigo. Cada caso vira uma linha PASSOU / FALHOU / INFO em
# arboviroses_metricas.testes_auditabilidade e num CSV.
#
#   T1 Idempotência          Rodar a Gold duas vezes com a mesma entrada produz
#                            tabelas idênticas (impressão digital de cada tabela).
#   T2 Reprocessamento do    Reconstruir Bronze -> Silver -> Gold a partir da cópia
#      dado bruto            bruta reproduz exatamente a Silver e a Gold.
#   T3 Recomputação          Um SQL escrito à parte, direto sobre a Bronze, chega aos
#      independente          mesmos casos prováveis, confirmados e óbitos por ano.
#   T4 Integridade do        Cada arquivo guardado em raw/historico/ tem o SHA-256
#      histórico             registrado no manifesto e no próprio nome.
#   T5 Injeção de falhas     Rede fora do ar, ZIP truncado, ZIP inválido, CSV vazio e
#                            download interrompido: a entrada ruim é rejeitada, o
#                            arquivo anterior fica intacto e a Gold não muda.
#   T6 Viagem no tempo       Versões anteriores das tabelas continuam legíveis.
#   T7 Linhagem              Cada tabela Gold aponta para a execução e para a
#                            assinatura (hashes) dos arquivos de origem; a assinatura
#                            é recalculada a partir do manifesto e confere.
#
# A primeira execução cria o schema isolado com um reprocessamento completo
# (tempo de uma execução completa do pipeline). Depois, cada teste roda o
# pipeline de 1 a 6 vezes.
# ==============================================================================

dbutils.widgets.dropdown("agravo", "dengue", ["dengue", "chikungunya", "zika"])
dbutils.widgets.text("uf", "MG")
dbutils.widgets.text("sufixo", "aud")
dbutils.widgets.text("caminho_pipeline", "./01_pipeline_arboviroses")
dbutils.widgets.text("ano_falha", "2026")
dbutils.widgets.text("anos_hash_historico", "2025,2026")
dbutils.widgets.text("ano_inicio_analise", "2022")
# Testes a rodar, separados por vírgula (texto: o multiselect do Databricks não
# aceita vários valores como padrão)
dbutils.widgets.text("testes", "T1,T2,T3,T4,T5,T6,T7")

AGRAVO = dbutils.widgets.get("agravo")
UF = dbutils.widgets.get("uf").strip().upper() or "MG"
# sufixo = "producao" -> MODO RÁPIDO, só leitura: os testes T3, T4, T6 e T7 rodam
# direto nas tabelas do artigo (dengue_mg), em minutos, sem criar schema isolado
# nem rodar o pipeline. T1, T2 e T5 exigem o schema isolado e são pulados.
SUFIXO = dbutils.widgets.get("sufixo").strip().lower() or "aud"
SOMENTE_LEITURA = SUFIXO in ("producao", "prod", "-")
CAMINHO_PIPELINE = dbutils.widgets.get("caminho_pipeline").strip()
ANO_FALHA = int(dbutils.widgets.get("ano_falha") or 2026)
ANOS_HASH = [int(a) for a in dbutils.widgets.get("anos_hash_historico").replace(" ", "").split(",") if a.isdigit()]
ANO_INICIO = int(dbutils.widgets.get("ano_inicio_analise") or 2022)
TESTES = {t.strip().upper() for t in dbutils.widgets.get("testes").split(",") if t.strip()}
if SUFIXO in ("producao", "prod", "-"):
    _pulados = TESTES & {"T1", "T2", "T5"}
    TESTES -= {"T1", "T2", "T5"}
    print(f"Modo rápido (só leitura, tabelas de produção). Testes: {sorted(TESTES)}"
          + (f"; pulados por exigirem o schema isolado: {sorted(_pulados)}" if _pulados else ""))


# Tempo máximo de cada execução do pipeline. Com 0 ("sem limite") o serverless
# pode encerrar a execução filha em ~1 h; um limite explícito e alto evita isso.
TIMEOUT_S = 8 * 3600

# COMMAND ----------

# DBTITLE 1,Configuração
import os
import json
import time
import hashlib
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOGOS = [r[0] for r in spark.sql("SHOW CATALOGS").collect()]
CATALOG = next((c for c in CATALOGOS if c.lower() in {"workspace", "main"}), None) or next(
    c for c in CATALOGOS if c.lower() not in {"hive_metastore", "system", "samples"}
)
UF_CODIGO = {
    "RO": 11, "AC": 12, "AM": 13, "RR": 14, "PA": 15, "AP": 16, "TO": 17, "MA": 21, "PI": 22,
    "CE": 23, "RN": 24, "PB": 25, "PE": 26, "AL": 27, "SE": 28, "BA": 29, "MG": 31, "ES": 32,
    "RJ": 33, "SP": 35, "PR": 41, "SC": 42, "RS": 43, "MS": 50, "MT": 51, "GO": 52, "DF": 53,
}[UF]
# Mesma codificação de CLASSI_FIN do pipeline (primeira célula do 01)
CODIGOS = {
    "dengue": {"confirmado": (10, 11, 12), "nao_provavel": (5,), "prefixo": "DENG"},
    "chikungunya": {"confirmado": (13, 1), "nao_provavel": (5, 2, 10, 11, 12), "prefixo": "CHIK"},
    "zika": {"confirmado": (1,), "nao_provavel": (2,), "prefixo": "ZIKA"},
}[AGRAVO]

SCHEMA_BASE = f"{AGRAVO}_{UF.lower()}"
SCHEMA_AUD = SCHEMA_BASE if SOMENTE_LEITURA else f"{SCHEMA_BASE}_{SUFIXO}"
P_AUD = f"{CATALOG}.{SCHEMA_AUD}"
RAW_SCHEMA = "dengue_mg" if AGRAVO == "dengue" else f"{AGRAVO}_raw"
RAW_PATH = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/raw"
MANIFESTO = f"{CATALOG}.{RAW_SCHEMA}.source_manifest"
GOLD = f"gold_{AGRAVO}"
TAB_RESULTADOS = f"{CATALOG}.arboviroses_metricas.testes_auditabilidade"
ID_BATERIA = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.arboviroses_metricas")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.arboviroses_metricas.arquivos")

# Tabelas que mudam a cada execução por definição (histórico, carimbos de
# execução, comparação com a execução anterior) e por isso não entram na
# comparação de idempotência. Todas as demais Gold entram.
GOLD_FORA_DA_COMPARACAO = {
    f"{GOLD}_linhagem", f"{GOLD}_testes_qualidade", f"{GOLD}_snapshot_semanal",
    f"{GOLD}_revisao_dados", f"{GOLD}_revisao_resumo",
}
# Colunas de carimbo de execução, ignoradas na impressão digital
COLUNAS_VOLATEIS = {
    "_ingestion_timestamp", "_run_id", "run_id", "execution_id", "processed_at",
    "validado_em", "executado_em", "processado_em",
}

RESULTADOS = []


def registrar(teste, caso, resultado, detalhe, **extra):
    """Grava o caso NA HORA (não só no fim): se a bateria for interrompida, o que
    já rodou continua salvo em testes_auditabilidade."""
    linha = {
        "bateria": ID_BATERIA, "teste": teste, "caso": caso, "resultado": resultado,
        "detalhe": str(detalhe)[:2000], "extra": json.dumps(extra, ensure_ascii=False, default=str),
        "executado_em": datetime.now(timezone.utc),
    }
    RESULTADOS.append(linha)
    print(f"[{resultado:<7}] {teste} | {caso}: {str(detalhe)[:300]}")
    try:
        (
            spark.createDataFrame(
                [linha],
                "bateria string, teste string, caso string, resultado string, detalhe string, extra string, "
                "executado_em timestamp",
            )
            .withColumn("agravo", F.lit(AGRAVO)).withColumn("uf", F.lit(UF)).withColumn("schema", F.lit(SCHEMA_AUD))
            .write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(TAB_RESULTADOS)
        )
    except Exception as e:
        print(f"   (não foi possível gravar o caso agora: {str(e)[:150]})")

# COMMAND ----------

# DBTITLE 1,Funções: impressão digital das tabelas e execução do pipeline
PADRAO_PIPELINE = {
    "forcar_reprocessamento": "nao", "modo_execucao": "completo", "semanas_consecutivas": "2",
    "anos_excluidos_canal": "", "rotulo_execucao": "base", "ano_inicio_analise": str(ANO_INICIO),
    "data_disponibilidade": "DT_DIGITA", "remover_duplicados_sinan": "nao", "exportar_microdados": "nao",
    "excluir_chikungunya": "nao", "agravo": AGRAVO, "uf": UF, "ano_inicio_fonte": "2016",
    "sufixo_schema": SUFIXO, "usar_cache_ibge": "sim", "simular_ano_alterado": "",
    "benchmark_granularidade": "nao", "repeticoes_benchmark": "1", "exportar_csv": "nao",
    "experimento": "auditabilidade", "configuracao": "", "repeticao": "", "aquecimento": "nao",
    "simular_falha": "", "simular_falha_ano": str(ANO_FALHA),
}


def rodar_pipeline(configuracao, **args):
    """Roda o 01 no schema isolado e devolve o JSON de saída."""
    a = {**PADRAO_PIPELINE, **{k: str(v) for k, v in args.items()}, "configuracao": configuracao}
    t0 = time.perf_counter()
    saida = dbutils.notebook.run(CAMINHO_PIPELINE, TIMEOUT_S, a)
    info = json.loads(saida)
    info["duracao_s"] = round(time.perf_counter() - t0, 1)
    print(f"   pipeline [{configuracao}] -> {info.get('status')} em {info['duracao_s']} s")
    return info


# Colunas calculadas com percentile_approx (mediana, P75, P90, quartis do canal):
# o algoritmo aproximado pode variar levemente conforme a disposição física dos
# arquivos, que muda quando a tabela é regravada. A comparação informa à parte
# quando só elas diferem.
MARCAS_APROX = ("mediana", "p10", "p75", "p90", "q1", "q2", "q3", "pct_do_final", "antecedencia")


def _eh_aprox(nome):
    n = nome.lower()
    return any(m in n for m in MARCAS_APROX)


def impressao_digital(tabela, versao=None, sem_aprox=False):
    """(linhas, soma dos hashes das linhas). Independe da ordem das linhas e das
    colunas. Números de ponto flutuante são arredondados a 6 casas, porque a
    ordem de soma distribuída do Spark pode mudar o último dígito sem mudar o
    resultado. sem_aprox=True ignora as colunas de percentil aproximado."""
    df = spark.read.option("versionAsOf", versao).table(tabela) if versao is not None else spark.table(tabela)
    colunas = []
    for campo in sorted(df.schema.fields, key=lambda f: f.name):
        if campo.name in COLUNAS_VOLATEIS or (sem_aprox and _eh_aprox(campo.name)):
            continue
        c = F.col(f"`{campo.name}`")
        if isinstance(campo.dataType, (T.DoubleType, T.FloatType, T.DecimalType)):
            c = F.round(c.cast("double"), 6)
        elif not isinstance(campo.dataType, (T.StringType, T.IntegerType, T.LongType, T.ShortType,
                                             T.BooleanType, T.DateType, T.TimestampType, T.ByteType)):
            c = F.to_json(F.struct(c))  # arrays/structs/maps
        colunas.append(c.alias(campo.name))
    if not colunas:
        return (df.count(), "0")
    h = F.xxhash64(*colunas).cast("decimal(38,0)")
    r = df.select(F.count("*").alias("n"), F.sum(h).alias("s")).first()
    return (int(r["n"]), str(r["s"]))


def tabelas_gold(prefixo_schema):
    return sorted(
        r["tableName"] for r in spark.sql(f"SHOW TABLES IN {prefixo_schema}").collect()
        if r["tableName"].startswith(f"{GOLD}_") and r["tableName"] not in GOLD_FORA_DA_COMPARACAO
        and not r.isTemporary
    )


def impressoes(prefixo_schema, tabelas):
    return {
        t: (impressao_digital(f"{prefixo_schema}.{t}"), impressao_digital(f"{prefixo_schema}.{t}", sem_aprox=True))
        for t in tabelas
    }


def comparar_impressoes(teste, rotulo, antes, depois):
    exatas = [t for t in antes if antes[t][0] != depois.get(t, (None, None))[0]]
    reais = [t for t in antes if antes[t][1] != depois.get(t, (None, None))[1]]
    linhas = {t: v[0][0] for t, v in antes.items()}
    if reais:
        registrar(teste, rotulo, "FALHOU",
                  f"{len(reais)} de {len(antes)} tabelas mudaram: {', '.join(reais[:10])}",
                  diferentes={t: [antes[t][1], depois.get(t, (None, None))[1]] for t in reais})
    elif exatas:
        registrar(teste, rotulo, "PASSOU",
                  f"{len(antes)} tabelas com as mesmas linhas e valores; em {len(exatas)} "
                  f"({', '.join(exatas[:6])}) só colunas de percentil aproximado variaram",
                  linhas=linhas)
    else:
        registrar(teste, rotulo, "PASSOU", f"{len(antes)} tabelas idênticas (linhas e conteúdo)", linhas=linhas)
    return not reais

# COMMAND ----------

# DBTITLE 1,Preparação: cria o schema isolado (reprocessamento completo)
if SOMENTE_LEITURA:
    print(f"Modo rápido: usando {P_AUD} (produção), sem rodar o pipeline.")
    PREP = None
elif not spark.catalog.tableExists(f"{P_AUD}.silver_{SCHEMA_BASE}"):
    print(f"Criando {P_AUD} com um reprocessamento completo…")
    PREP = rodar_pipeline("preparacao", forcar_reprocessamento="sim")
else:
    print(f"{P_AUD} já existe; reaproveitado.")
    PREP = None
GOLDS = tabelas_gold(P_AUD)
print(f"{len(GOLDS)} tabelas Gold entram nas comparações.")

# COMMAND ----------

# DBTITLE 1,T1 – Idempotência da Gold
if "T1" in TESTES:
    antes = impressoes(P_AUD, GOLDS)
    rodar_pipeline("T1_idempotencia", modo_execucao="somente_gold")
    depois = impressoes(P_AUD, GOLDS)
    comparar_impressoes("T1", "Gold recalculada com a mesma entrada", antes, depois)

# COMMAND ----------

# DBTITLE 1,T2 – Reprocessamento a partir do dado bruto (Bronze -> Silver -> Gold)
if "T2" in TESTES:
    t_silver = f"{P_AUD}.silver_{SCHEMA_BASE}"
    s_antes = impressao_digital(t_silver)  # a Silver não tem percentis
    g_antes = impressoes(P_AUD, GOLDS)
    rodar_pipeline("T2_reprocessamento", forcar_reprocessamento="sim")
    s_depois = impressao_digital(t_silver)
    registrar("T2", "Silver reconstruída do arquivo bruto",
              "PASSOU" if s_antes == s_depois else "FALHOU",
              f"antes {s_antes[0]:,} linhas, depois {s_depois[0]:,} linhas; conteúdo "
              + ("idêntico" if s_antes == s_depois else "DIFERENTE"))
    comparar_impressoes("T2", "Gold reconstruída do arquivo bruto", g_antes, impressoes(P_AUD, GOLDS))

    # Produção x isolado: só faz sentido se os dois processaram a mesma versão da fonte
    t_proc_prod = f"{CATALOG}.{SCHEMA_BASE}.fonte_processada"
    t_proc_aud = f"{P_AUD}.fonte_processada"
    if spark.catalog.tableExists(t_proc_prod) and spark.catalog.tableExists(t_proc_aud):
        v_prod = {r["year"]: r["sha256"] for r in spark.table(t_proc_prod).collect()}
        v_aud = {r["year"]: r["sha256"] for r in spark.table(t_proc_aud).collect()}
        if v_prod == v_aud:
            t = f"{GOLD}_annual"
            igual = (impressao_digital(f"{CATALOG}.{SCHEMA_BASE}.{t}", sem_aprox=True)
                     == impressao_digital(f"{P_AUD}.{t}", sem_aprox=True))
            registrar("T2", "Produção x schema isolado (mesma versão da fonte)",
                      "PASSOU" if igual else "FALHOU", f"{t} " + ("idêntica" if igual else "diferente"))
        else:
            registrar("T2", "Produção x schema isolado", "INFO",
                      "versões da fonte diferentes; comparação não aplicável",
                      anos_diferentes=sorted(a for a in v_aud if v_aud.get(a) != v_prod.get(a)))

# COMMAND ----------

# DBTITLE 1,T3 – Recomputação independente direto da Bronze
# SQL escrito do zero a partir da documentação das regras (não reaproveita o
# código do pipeline): residência na UF, remoção de linhas idênticas, ano
# epidemiológico pela semana de início dos sintomas e regras de classificação.
if "T3" in TESTES:
    bronze = f"{P_AUD}.bronze_{SCHEMA_BASE}"
    cols_b = [c for c in spark.table(bronze).columns if c not in ("_ingestion_timestamp", "_run_id")]
    distintas = ", ".join(f"`{c}`" for c in cols_b)

    def data_sql(col):
        if col not in cols_b:
            return "CAST(NULL AS DATE)"
        x = f"trim(cast(`{col}` AS STRING))"
        return "coalesce(" + ", ".join(
            f"to_date(try_to_timestamp({x}, '{fmt}'))" for fmt in ("yyyy-MM-dd", "yyyyMMdd", "dd/MM/yyyy", "yyyy/MM/dd")
        ) + ")"

    def int_sql(col):
        return f"try_cast(try_cast(trim(cast(`{col}` AS STRING)) AS DOUBLE) AS INT)" if col in cols_b else "CAST(NULL AS INT)"

    sem_col = "SEM_PRI" if "SEM_PRI" in cols_b else "SEM_NOT"
    conf = ",".join(str(c) for c in CODIGOS["confirmado"])
    nao_prov = ",".join(str(c) for c in CODIGOS["nao_provavel"])
    sql = f"""
    WITH r AS (
        SELECT *, regexp_replace(trim(cast(ID_MN_RESI AS STRING)), '[^0-9]', '') AS _mun,
               upper(trim(cast(SG_UF AS STRING))) AS _uf
        FROM {bronze}
    ),
    uf AS (
        -- residência na UF; depois remove linhas idênticas em todas as colunas
        SELECT DISTINCT {distintas} FROM r
        WHERE _mun LIKE '{UF_CODIGO}%'
           OR ((ID_MN_RESI IS NULL OR _mun = '') AND _uf IN ('{UF_CODIGO}', '{UF}'))
    ),
    c AS (
        SELECT {int_sql(sem_col)} AS sem, {data_sql('DT_SIN_PRI')} AS d_sint,
               {data_sql('DT_NOTIFIC')} AS d_not, CAST(`_source_year` AS INT) AS ano_arquivo,
               {int_sql('CLASSI_FIN')} AS cf, {int_sql('EVOLUCAO')} AS ev
        FROM uf
    ),
    a AS (
        SELECT coalesce(CASE WHEN sem >= 190001 THEN CAST(floor(sem / 100) AS INT) END,
                        year(d_sint), year(d_not), ano_arquivo) AS ano, cf, ev
        FROM c
    )
    SELECT ano,
           count(*) AS total_notificacoes,
           sum(CASE WHEN cf IS NULL OR cf NOT IN ({nao_prov}) THEN 1 ELSE 0 END) AS casos_provaveis,
           sum(CASE WHEN cf IN ({conf}) THEN 1 ELSE 0 END) AS casos_confirmados,
           sum(CASE WHEN ev = 2 AND cf IN ({conf}) THEN 1 ELSE 0 END) AS obitos
    FROM a WHERE ano >= {ANO_INICIO}
    GROUP BY ano
    """
    indep = {r["ano"]: r for r in spark.sql(sql).collect()}
    gold = {r["ano_analise"]: r for r in spark.table(f"{P_AUD}.{GOLD}_annual").collect()}
    linhas_t3 = []
    for ano in sorted(set(indep) | set(gold)):
        for ind in ["total_notificacoes", "casos_provaveis", "casos_confirmados", "obitos"]:
            vi = int(indep[ano][ind]) if ano in indep else None
            vg = int(gold[ano][ind]) if ano in gold and gold[ano][ind] is not None else None
            linhas_t3.append((ano, ind, vi, vg))
            ok = vi == vg
            registrar("T3", f"{ind} {ano}", "PASSOU" if ok else "FALHOU",
                      f"SQL independente = {vi}, Gold = {vg}")
    display(spark.createDataFrame(linhas_t3, "ano int, indicador string, sql_independente long, gold long"))

# COMMAND ----------

# DBTITLE 1,T4 – Integridade do histórico de versões da fonte
if "T4" in TESTES:
    def sha256_arquivo(caminho):
        h = hashlib.sha256()
        with open(caminho, "rb") as f:
            for bloco in iter(lambda: f.read(8 * 1024 * 1024), b""):
                h.update(bloco)
        return h.hexdigest()

    manif = spark.table(MANIFESTO).select("year", "sha256", "downloaded_at").collect()
    sha_manifesto = {(int(r["year"]), r["sha256"]) for r in manif}
    for ano in ANOS_HASH:
        pasta = os.path.join(RAW_PATH, "historico", str(ano))
        arquivos = sorted(os.listdir(pasta)) if os.path.isdir(pasta) else []
        if not arquivos:
            registrar("T4", f"histórico {ano}", "INFO", f"nenhuma versão arquivada em {pasta}")
            continue
        for nome in arquivos:
            sha = sha256_arquivo(os.path.join(pasta, nome))
            no_nome = sha[:12] in nome
            no_manifesto = (ano, sha) in sha_manifesto
            registrar("T4", f"{ano}/{nome}", "PASSOU" if (no_nome and no_manifesto) else "FALHOU",
                      f"SHA-256 {sha[:16]}… | confere com o nome: {no_nome} | registrado no manifesto: {no_manifesto}")
        # O arquivo em uso é a versão mais recente do manifesto
        zip_atual = os.path.join(RAW_PATH, str(ano), f"{CODIGOS['prefixo']}BR{str(ano)[-2:]}.csv.zip")
        if os.path.exists(zip_atual):
            ult = max((r for r in manif if int(r["year"]) == ano), key=lambda r: r["downloaded_at"], default=None)
            sha_atual = sha256_arquivo(zip_atual)
            ok = ult is not None and ult["sha256"] == sha_atual
            registrar("T4", f"{ano} arquivo em uso", "PASSOU" if ok else "FALHOU",
                      f"SHA-256 do arquivo em uso {'=' if ok else '≠'} última entrada do manifesto")
        registrar("T4", f"{ano} versões arquivadas", "INFO",
                  f"{len(arquivos)} versão(ões) em raw/historico/{ano}")

# COMMAND ----------

# DBTITLE 1,T5 – Injeção de falhas na fonte
ESPERADO = {
    "rede": "INDISPONIVEL_MANTEVE_CACHE",
    "zip_truncado": "ERRO_MANTEVE_CACHE",
    "zip_invalido": "ERRO_MANTEVE_CACHE",
    "csv_vazio": "ERRO_MANTEVE_CACHE",
    "download_interrompido": "ERRO_MANTEVE_CACHE",
}

if "T5" in TESTES:
    yy = str(ANO_FALHA)[-2:]
    zip_ano = os.path.join(RAW_PATH, str(ANO_FALHA), f"{CODIGOS['prefixo']}BR{yy}.csv.zip")
    csv_ano = os.path.join(RAW_PATH, str(ANO_FALHA), f"{CODIGOS['prefixo']}BR{yy}.csv")

    def estado_fonte():
        def arq(p):
            if not os.path.exists(p):
                return None
            st = os.stat(p)
            return (st.st_size, int(st.st_mtime))
        n_manif = spark.table(MANIFESTO).filter(F.col("year") == ANO_FALHA).count()
        return {"zip": arq(zip_ano), "csv": arq(csv_ano), "manifesto": n_manif}

    for falha, esperado in ESPERADO.items():
        antes_fonte = estado_fonte()
        antes_gold = impressao_digital(f"{P_AUD}.{GOLD}_annual")
        info = rodar_pipeline(f"T5_{falha}", simular_falha=falha, simular_falha_ano=ANO_FALHA)
        status = info.get("fontes", {}).get(str(ANO_FALHA))
        depois_fonte = estado_fonte()
        depois_gold = impressao_digital(f"{P_AUD}.{GOLD}_annual")
        sobras = [f for f in os.listdir(os.path.dirname(zip_ano)) if f.endswith(".part")]
        ok = (status == esperado and antes_fonte == depois_fonte and antes_gold == depois_gold and not sobras)
        registrar(
            "T5", falha, "PASSOU" if ok else "FALHOU",
            f"status do ano {ANO_FALHA}: {status} (esperado {esperado}); arquivo e manifesto "
            f"{'intactos' if antes_fonte == depois_fonte else 'ALTERADOS'}; Gold "
            f"{'inalterada' if antes_gold == depois_gold else 'ALTERADA'}; temporários restantes: {len(sobras)}",
            saida_pipeline=info.get("status"),
        )

# COMMAND ----------

# DBTITLE 1,T6 – Viagem no tempo (versões anteriores legíveis)
if "T6" in TESTES:
    for schema in [P_AUD, f"{CATALOG}.{SCHEMA_BASE}"]:
        t = f"{schema}.{GOLD}_annual"
        if not spark.catalog.tableExists(t):
            continue
        hist = spark.sql(f"DESCRIBE HISTORY {t}").select("version", "timestamp").orderBy("version").collect()
        amostra = hist if len(hist) <= 10 else hist[:5] + hist[-5:]  # as 5 mais antigas e as 5 mais novas
        legiveis, ilegiveis = [], []
        for v in amostra:
            try:
                spark.read.option("versionAsOf", v["version"]).table(t).count()
                legiveis.append(v)
            except Exception:
                ilegiveis.append(v["version"])
        registrar("T6", f"{t}: versões", "PASSOU" if legiveis else "FALHOU",
                  f"{len(legiveis)} de {len(amostra)} versões testadas são legíveis ({len(hist)} no histórico); "
                  f"ilegíveis (removidas pelo VACUUM): {ilegiveis[:10] or 'nenhuma'}")
        if len(legiveis) >= 2:
            v0, v1 = legiveis[0], legiveis[-1]
            antiga = {r["ano_analise"]: r["casos_provaveis"] for r in
                      spark.read.option("versionAsOf", v0["version"]).table(t).collect()}
            atual = {r["ano_analise"]: r["casos_provaveis"] for r in spark.table(t).collect()}
            mudancas = {a: (antiga.get(a), atual.get(a)) for a in sorted(atual) if antiga.get(a) != atual.get(a)}
            registrar("T6", f"{t}: versão {v0['version']} ({v0['timestamp']}) x atual", "INFO",
                      "casos prováveis por ano iguais" if not mudancas else
                      f"anos revisados entre as versões: {mudancas}")

# COMMAND ----------

# DBTITLE 1,T7 – Linhagem: da tabela ao hash do arquivo de origem
if "T7" in TESTES:
    linh = spark.table(f"{P_AUD}.{GOLD}_linhagem")
    ultimo = linh.orderBy(F.desc("executado_em")).first()
    run_id, assinatura = ultimo["run_id"], ultimo["assinatura_fonte"]

    # Assinatura recalculada a partir do manifesto (última versão de cada ano
    # registrada até o momento da execução), com a mesma regra do pipeline
    if spark.catalog.tableExists(f"{P_AUD}.fonte_processada"):
        anos = sorted(int(r["year"]) for r in spark.table(f"{P_AUD}.fonte_processada").collect())
    else:  # schema sem a tabela (ex.: produção que só rodou somente_gold): anos da própria linhagem
        anos = sorted(int(a) for a in json.loads(ultimo["parametros"] or "{}").get("anos_fonte", []))
    manif = (
        spark.table(MANIFESTO).filter(F.col("downloaded_at") <= F.lit(ultimo["executado_em"]))
        .select("year", "sha256", "downloaded_at").collect()
    )
    ult_por_ano = {}
    for r in sorted(manif, key=lambda r: r["downloaded_at"]):
        ult_por_ano[int(r["year"])] = {"sha256": r["sha256"]}
    recalc = hashlib.md5(
        "|".join(f"{a}:{(ult_por_ano.get(a) or {}).get('sha256', '')}" for a in anos).encode()
    ).hexdigest()
    proc = {a: (ult_por_ano.get(a) or {}).get("sha256") for a in anos}
    registrar("T7", "assinatura da fonte recalculada", "PASSOU" if recalc == assinatura else "FALHOU",
              f"linhagem {assinatura[:12]}… | recalculada do manifesto {recalc[:12]}…",
              anos=sorted(proc))

    tabelas_run = [r["tabela"] for r in linh.filter(F.col("run_id") == run_id).collect()]
    sem_prop, divergentes = [], []
    for t in tabelas_run:
        props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {t}").collect()}
        if "pipeline.run_id" not in props:
            sem_prop.append(t)
        elif props.get("pipeline.run_id") != run_id or props.get("pipeline.assinatura_fonte") != assinatura:
            divergentes.append(t)
    registrar("T7", "propriedades das tabelas", "PASSOU" if not (sem_prop or divergentes) else "FALHOU",
              f"{len(tabelas_run)} tabelas da última execução; sem propriedades: {len(sem_prop)}; "
              f"apontando para outra execução: {len(divergentes)}")
    par = json.loads(ultimo["parametros"] or "{}")
    registrar("T7", "parâmetros registrados", "PASSOU" if par else "FALHOU",
              ", ".join(f"{k}={v}" for k, v in list(par.items())[:12]))

# COMMAND ----------

# DBTITLE 1,Resumo e gravação
if RESULTADOS:
    df_res = spark.createDataFrame(
        RESULTADOS,
        "bateria string, teste string, caso string, resultado string, detalhe string, extra string, "
        "executado_em timestamp",
    ).withColumn("agravo", F.lit(AGRAVO)).withColumn("uf", F.lit(UF)).withColumn("schema", F.lit(SCHEMA_AUD))
    # (cada caso já foi gravado em TAB_RESULTADOS no momento em que rodou)

    pasta = f"/Volumes/{CATALOG}/arboviroses_metricas/arquivos/auditabilidade_{ID_BATERIA}"
    os.makedirs(pasta, exist_ok=True)
    df_res.toPandas().to_csv(os.path.join(pasta, "testes_auditabilidade.csv"), index=False, encoding="utf-8-sig")

    display(df_res.groupBy("teste").pivot("resultado", ["PASSOU", "FALHOU", "INFO"]).count().orderBy("teste"))
    display(df_res.filter(F.col("resultado") == "FALHOU"))
    n_falhou = df_res.filter(F.col("resultado") == "FALHOU").count()
    print(f"Bateria {ID_BATERIA}: {len(RESULTADOS)} casos, {n_falhou} falha(s). CSV em {pasta}")