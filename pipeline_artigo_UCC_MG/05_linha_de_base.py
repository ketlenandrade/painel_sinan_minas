# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %pip install duckdb --quiet

# COMMAND ----------

# DBTITLE 1,Sobre este notebook
# ==============================================================================
# 05 – LINHA DE BASE: A MESMA CARGA EM TRÊS MOTORES 
# ==============================================================================
# Este notebook executa a MESMA carga de redução dos dados (o núcleo do pipeline) em três motores:
#   pandas  – script tradicional numa máquina só, lendo em blocos;
#   duckdb  – banco analítico embutido, numa máquina só;
#   spark   – o motor do pipeline, no mesmo compute.
# Carga (igual nos três):
#   1. ler os CSV anuais do SINAN (só as colunas necessárias);
#   2. filtrar residentes na UF (município de residência ou, sem ele, a UF);
#   3. derivar ano e semana epidemiológicos;
#   4. contar notificações, casos prováveis, confirmados e óbitos confirmados por
#      município x ano x semana e por ano, e a incidência anual por 100 mil hab.
# O que fica de fora de propósito: remoção de duplicatas exatas, Bronze/Silver
# persistidas, testes de qualidade, linhagem. É exatamente o que a arquitetura
# acrescenta; a diferença de tempo entre a linha de base e o pipeline é o custo
# dessas garantias.
#
# Cada motor roda 1 aquecimento + N repetições, em ordem sorteada. Os resultados
# dos três motores são comparados entre si (devem ser idênticos) e com a Gold.
# ==============================================================================

dbutils.widgets.text("anos", "2022,2023,2024,2025,2026")
dbutils.widgets.text("uf", "MG")
dbutils.widgets.text("n_repeticoes", "5")
dbutils.widgets.text("motores", "pandas,duckdb,spark")  # separados por vírgula
dbutils.widgets.text("experimento", "linha_de_base")

ANOS = [int(a) for a in dbutils.widgets.get("anos").replace(" ", "").split(",") if a.isdigit()]
UF = dbutils.widgets.get("uf").strip().upper() or "MG"
N_REP = max(1, int(dbutils.widgets.get("n_repeticoes") or 5))
MOTORES = [m.strip().lower() for m in dbutils.widgets.get("motores").split(",")
           if m.strip().lower() in ("pandas", "duckdb", "spark")]
EXPERIMENTO = dbutils.widgets.get("experimento").strip() or "linha_de_base"

# COMMAND ----------

# DBTITLE 1,Configuração
import os
import time
import random
import hashlib
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

CATALOGOS = [r[0] for r in spark.sql("SHOW CATALOGS").collect()]
CATALOG = next((c for c in CATALOGOS if c.lower() in {"workspace", "main"}), None) or next(
    c for c in CATALOGOS if c.lower() not in {"hive_metastore", "system", "samples"}
)
UF_CODIGO = {
    "RO": 11, "AC": 12, "AM": 13, "RR": 14, "PA": 15, "AP": 16, "TO": 17, "MA": 21, "PI": 22,
    "CE": 23, "RN": 24, "PB": 25, "PE": 26, "AL": 27, "SE": 28, "BA": 29, "MG": 31, "ES": 32,
    "RJ": 33, "SP": 35, "PR": 41, "SC": 42, "RS": 43, "MS": 50, "MT": 51, "GO": 52, "DF": 53,
}[UF]
RAW = f"/Volumes/{CATALOG}/dengue_mg/raw"
SCHEMA = f"dengue_{UF.lower()}"
TAB_SAIDA = f"{CATALOG}.arboviroses_metricas.linha_de_base"
COLUNAS = ["ID_MN_RESI", "SG_UF", "SEM_PRI", "DT_SIN_PRI", "DT_NOTIFIC", "CLASSI_FIN", "EVOLUCAO"]
CONFIRMADO = (10, 11, 12)
NAO_PROVAVEL = (5,)

ARQUIVOS = [(a, os.path.join(RAW, str(a), f"DENGBR{str(a)[-2:]}.csv")) for a in ANOS]
faltando = [p for _, p in ARQUIVOS if not os.path.exists(p)]
if faltando:
    raise FileNotFoundError(f"Arquivos não encontrados (rode o pipeline antes): {faltando}")

TAMANHO_MB = sum(os.path.getsize(p) for _, p in ARQUIVOS) / 1e6
print(f"{len(ARQUIVOS)} arquivos, {TAMANHO_MB:,.0f} MB de CSV; motores: {MOTORES}")

# COMMAND ----------

# DBTITLE 1,Motor 1 – pandas (leitura em blocos)
def _datas_pandas(s):
    s = s.astype("string").str.strip()
    d = pd.to_datetime(s, format="%Y-%m-%d", errors="coerce")
    for fmt in ("%Y%m%d", "%d/%m/%Y", "%Y/%m/%d"):
        d = d.fillna(pd.to_datetime(s, format=fmt, errors="coerce"))
    return d


def _int_pandas(s):
    return np.floor(pd.to_numeric(s.astype("string").str.strip(), errors="coerce")).astype("Int64")


def rodar_pandas(arquivos):
    partes, lidas, amostra = [], 0, None
    for ano_arq, caminho in arquivos:
        leitor = pd.read_csv(
            caminho, usecols=lambda c: c.strip().upper() in COLUNAS, dtype=str,
            encoding="latin-1", chunksize=1_000_000, on_bad_lines="skip",
        )
        for bloco in leitor:
            bloco.columns = [c.strip().upper() for c in bloco.columns]
            lidas += len(bloco)
            if amostra is None:
                amostra = {c: bloco[c].dropna().astype(str).head(3).tolist() for c in bloco.columns}
            for c in COLUNAS:
                if c not in bloco.columns:
                    bloco[c] = pd.NA
            mun = bloco["ID_MN_RESI"].astype("string").str.strip().str.replace(r"[^0-9]", "", regex=True)
            uf = bloco["SG_UF"].astype("string").str.strip().str.upper()
            sem_mun = bloco["ID_MN_RESI"].isna() | (mun.fillna("") == "")
            na_uf = mun.fillna("").str.startswith(str(UF_CODIGO)) | (sem_mun & uf.isin([str(UF_CODIGO), UF]))
            b = bloco[na_uf.fillna(False).astype(bool)]
            if b.empty:
                continue
            sem = _int_pandas(b["SEM_PRI"])
            cf = _int_pandas(b["CLASSI_FIN"])
            ev = _int_pandas(b["EVOLUCAO"])
            com_ano = (sem >= 190001).fillna(False).astype(bool)
            ano = (sem // 100).where(com_ano)
            ano = ano.fillna(_datas_pandas(b["DT_SIN_PRI"]).dt.year.astype("Int64"))
            ano = ano.fillna(_datas_pandas(b["DT_NOTIFIC"]).dt.year.astype("Int64")).fillna(ano_arq)
            semana = (sem % 100).where(com_ano, sem.where(sem.between(1, 53).fillna(False).astype(bool)))
            conf = cf.isin(CONFIRMADO).fillna(False).astype(bool)
            partes.append(pd.DataFrame({
                "mun": mun.loc[b.index].str[:6].where((mun.loc[b.index].str.len() >= 6).fillna(False).astype(bool)),
                "ano": ano.astype("int64"), "semana": semana,
                "notificacoes": 1,
                "provaveis": (cf.isna() | ~cf.isin(NAO_PROVAVEL).fillna(False).astype(bool)).astype(int),
                "confirmados": conf.astype(int),
                "obitos": ((ev == 2).fillna(False).astype(bool) & conf).astype(int),
            }))
    if not partes:
        raise ValueError(
            f"pandas: nenhuma linha de residentes em {UF} em {lidas:,} linhas lidas. "
            f"Colunas e exemplos do primeiro bloco: {amostra}. Rode só com motores = duckdb,spark "
            "e me mande esta mensagem."
        )
    d = pd.concat(partes, ignore_index=True)
    mun_sem = d.groupby(["mun", "ano", "semana"], dropna=False)[
        ["notificacoes", "provaveis", "confirmados", "obitos"]].sum().reset_index()
    anual = d.groupby("ano")[["notificacoes", "provaveis", "confirmados", "obitos"]].sum().reset_index()
    return anual, len(d), len(mun_sem)

# COMMAND ----------

# DBTITLE 1,Motor 2 – DuckDB
def _colunas_arquivo(caminho):
    with open(caminho, encoding="latin-1") as f:
        return {c.strip().strip('"').upper(): c.strip().strip('"') for c in f.readline().strip().split(",")}


def _sql_duckdb(arquivos):
    partes = []
    for ano_arq, caminho in arquivos:
        cab = _colunas_arquivo(caminho)
        col = {c: (f'"{cab[c]}"' if c in cab else "NULL") for c in COLUNAS}
        partes.append(f"""
            SELECT {col['ID_MN_RESI']} AS id_mun, {col['SG_UF']} AS sg_uf, {col['SEM_PRI']} AS sem_pri,
                   {col['DT_SIN_PRI']} AS dt_sin, {col['DT_NOTIFIC']} AS dt_not, {col['CLASSI_FIN']} AS cf,
                   {col['EVOLUCAO']} AS ev, {ano_arq} AS ano_arq
            FROM read_csv('{caminho}', header = true, all_varchar = true, ignore_errors = true,
                          encoding = 'latin-1')""")
    data = lambda c: "coalesce(" + ", ".join(
        f"try_strptime(trim({c}), '{f}')::DATE" for f in ("%Y-%m-%d", "%Y%m%d", "%d/%m/%Y", "%Y/%m/%d")) + ")"
    inteiro = lambda c: f"floor(try_cast(trim({c}) AS DOUBLE))::BIGINT"
    return f"""
    WITH b AS ({' UNION ALL '.join(partes)}),
    r AS (SELECT *, regexp_replace(coalesce(trim(id_mun), ''), '[^0-9]', '', 'g') AS mun,
                 upper(trim(sg_uf)) AS uf FROM b),
    f AS (SELECT * FROM r
          WHERE mun LIKE '{UF_CODIGO}%'
             OR ((id_mun IS NULL OR mun = '') AND uf IN ('{UF_CODIGO}', '{UF}'))),
    c AS (SELECT CASE WHEN length(mun) >= 6 THEN substr(mun, 1, 6) END AS mun,
                 {inteiro('sem_pri')} AS sem, {inteiro('cf')} AS cf, {inteiro('ev')} AS ev,
                 {data('dt_sin')} AS d_sin, {data('dt_not')} AS d_not, ano_arq FROM f),
    a AS (SELECT mun,
                 coalesce(CASE WHEN sem >= 190001 THEN sem // 100 END, year(d_sin), year(d_not), ano_arq) AS ano,
                 CASE WHEN sem >= 190001 THEN sem % 100 WHEN sem BETWEEN 1 AND 53 THEN sem END AS semana,
                 1 AS notificacoes,
                 CASE WHEN cf IS NULL OR cf NOT IN ({','.join(map(str, NAO_PROVAVEL))}) THEN 1 ELSE 0 END AS provaveis,
                 CASE WHEN cf IN ({','.join(map(str, CONFIRMADO))}) THEN 1 ELSE 0 END AS confirmados,
                 CASE WHEN ev = 2 AND cf IN ({','.join(map(str, CONFIRMADO))}) THEN 1 ELSE 0 END AS obitos
          FROM c)
    SELECT * FROM a"""


def rodar_duckdb(arquivos):
    import duckdb
    con = duckdb.connect()
    con.execute(f"CREATE TEMP TABLE base AS {_sql_duckdb(arquivos)}")
    mun_sem = con.execute("""SELECT mun, ano, semana, sum(notificacoes) n, sum(provaveis) p,
                                    sum(confirmados) c, sum(obitos) o
                             FROM base GROUP BY ALL""").fetchdf()
    anual = con.execute("""SELECT ano, sum(notificacoes)::BIGINT AS notificacoes, sum(provaveis)::BIGINT AS provaveis,
                                  sum(confirmados)::BIGINT AS confirmados, sum(obitos)::BIGINT AS obitos
                           FROM base GROUP BY ano ORDER BY ano""").fetchdf()
    n = con.execute("SELECT count(*) FROM base").fetchone()[0]
    con.close()
    return anual, int(n), len(mun_sem)

# COMMAND ----------

# DBTITLE 1,Motor 3 – Spark (mesmo compute do pipeline)
def rodar_spark(arquivos):
    partes = []
    for ano_arq, caminho in arquivos:
        df = (spark.read.option("header", "true").option("inferSchema", "false")
              .option("encoding", "ISO-8859-1").option("mode", "DROPMALFORMED").csv(caminho))
        for c in df.columns:
            if c.strip().upper() != c:
                df = df.withColumnRenamed(c, c.strip().upper())
        sel = [(F.col(c) if c in df.columns else F.lit(None).cast("string")).alias(c) for c in COLUNAS]
        partes.append(df.select(*sel, F.lit(ano_arq).alias("ano_arq")))
    b = partes[0]
    for p in partes[1:]:
        b = b.unionByName(p)

    def data(c):
        x = f"trim({c})"
        return F.expr("coalesce(" + ", ".join(
            f"to_date(try_to_timestamp({x}, '{f}'))" for f in ("yyyy-MM-dd", "yyyyMMdd", "dd/MM/yyyy", "yyyy/MM/dd")) + ")")

    def inteiro(c):
        return F.expr(f"CAST(floor(try_cast(trim({c}) AS DOUBLE)) AS BIGINT)")

    mun = F.regexp_replace(F.coalesce(F.trim("ID_MN_RESI"), F.lit("")), "[^0-9]", "")
    uf = F.upper(F.trim("SG_UF"))
    f = (b.withColumn("_mun", mun).withColumn("_uf", uf)
         .filter(F.col("_mun").startswith(str(UF_CODIGO))
                 | ((F.col("ID_MN_RESI").isNull() | (F.col("_mun") == "")) & F.col("_uf").isin(str(UF_CODIGO), UF))))
    sem, cf, ev = inteiro("SEM_PRI"), inteiro("CLASSI_FIN"), inteiro("EVOLUCAO")
    conf = cf.isin(*CONFIRMADO)
    a = f.select(
        F.when(F.length("_mun") >= 6, F.substring("_mun", 1, 6)).alias("mun"),
        F.coalesce(F.when(sem >= 190001, F.floor(sem / 100)).cast("bigint"),
                   F.year(data("DT_SIN_PRI")), F.year(data("DT_NOTIFIC")), F.col("ano_arq")).cast("bigint").alias("ano"),
        F.when(sem >= 190001, sem % 100).when(sem.between(1, 53), sem).alias("semana"),
        F.lit(1).alias("notificacoes"),
        F.when(cf.isNull() | ~cf.isin(*NAO_PROVAVEL), 1).otherwise(0).alias("provaveis"),
        F.when(conf, 1).otherwise(0).alias("confirmados"),
        F.when((ev == 2) & conf, 1).otherwise(0).alias("obitos"),
    ).cache()
    mun_sem = a.groupBy("mun", "ano", "semana").agg(*[F.sum(c).alias(c) for c in
                                                       ["notificacoes", "provaveis", "confirmados", "obitos"]])
    n_mun_sem = mun_sem.count()
    anual = (a.groupBy("ano").agg(*[F.sum(c).cast("bigint").alias(c) for c in
                                    ["notificacoes", "provaveis", "confirmados", "obitos"]])
             .orderBy("ano").toPandas())
    n = a.count()
    a.unpersist()
    return anual, int(n), int(n_mun_sem)

# COMMAND ----------

# DBTITLE 1,Execução (aquecimento + repetições em ordem sorteada)
MOTOR = {"pandas": rodar_pandas, "duckdb": rodar_duckdb, "spark": rodar_spark}


def impressao(anual):
    d = anual[["ano", "notificacoes", "provaveis", "confirmados", "obitos"]].astype("int64").sort_values("ano")
    return hashlib.md5(d.to_csv(index=False).encode()).hexdigest()[:16]


plano = [(m, 0, True) for m in MOTORES] + [(m, r, False) for m in MOTORES for r in range(1, N_REP + 1)]
aquec, validas = plano[: len(MOTORES)], plano[len(MOTORES):]
random.Random(20261023).shuffle(validas)
linhas, resultados = [], {}
for motor, rep, aq in aquec + validas:
    t0 = time.perf_counter()
    anual, n_registros, n_mun_sem = MOTOR[motor](ARQUIVOS)
    dur = time.perf_counter() - t0
    resultados[motor] = anual
    linhas.append((EXPERIMENTO, motor, rep, aq, float(dur), int(n_registros), int(n_mun_sem), impressao(anual),
                   len(ARQUIVOS), float(TAMANHO_MB), UF, datetime.now(timezone.utc)))
    print(f"{motor:<7} rep {rep:>2}{' (aquec.)' if aq else '         '} {dur:8.1f}s | "
          f"{n_registros:,} registros na UF | impressão {impressao(anual)}")

df_res = spark.createDataFrame(
    linhas,
    "experimento string, motor string, repeticao int, aquecimento boolean, duracao_segundos double, "
    "registros_uf long, linhas_municipio_semana long, impressao_resultado string, n_arquivos int, "
    "tamanho_csv_mb double, uf string, executado_em timestamp",
)
df_res.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(TAB_SAIDA)

# COMMAND ----------

# DBTITLE 1,Conferência: os três motores chegam ao mesmo resultado? E a Gold?
impressoes = {m: impressao(a) for m, a in resultados.items()}
print("Impressão do resultado anual por motor:", impressoes)
print("Os motores concordam:", "SIM" if len(set(impressoes.values())) == 1 else "NÃO")

ref = next(iter(resultados.values())).set_index("ano")
t_gold = f"{CATALOG}.{SCHEMA}.gold_dengue_annual"
if spark.catalog.tableExists(t_gold):
    gold = (spark.table(t_gold).select("ano_analise", "total_notificacoes", "casos_provaveis",
                                       "casos_confirmados", "obitos").toPandas()
            .rename(columns={"ano_analise": "ano", "total_notificacoes": "notificacoes",
                             "casos_provaveis": "provaveis", "casos_confirmados": "confirmados"})
            .set_index("ano"))
    comp = ref.join(gold, lsuffix="_linha_base", rsuffix="_gold", how="inner")
    for c in ["notificacoes", "provaveis", "confirmados", "obitos"]:
        comp[f"dif_{c}"] = comp[f"{c}_linha_base"] - comp[f"{c}_gold"]
    print("Diferença linha de base - Gold (esperada: duplicatas exatas, que o pipeline remove e a\n"
          "linha de base não; e linhas malformadas tratadas de modo diferente por cada leitor):")
    if len(comp):
        display(comp.reset_index())
    else:
        print("Nenhum ano em comum entre a linha de base e a Gold.")

display(
    df_res.filter(~F.col("aquecimento")).groupBy("motor").agg(
        F.count("*").alias("n"), F.round(F.avg("duracao_segundos"), 1).alias("media_s"),
        F.round(F.stddev("duracao_segundos"), 1).alias("dp_s"),
        F.round(F.percentile_approx("duracao_segundos", 0.5), 1).alias("mediana_s"),
    ).orderBy("mediana_s")
)