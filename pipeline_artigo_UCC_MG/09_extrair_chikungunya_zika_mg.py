# Databricks notebook source
# DBTITLE 1,Sobre este notebook
# ==============================================================================
# 09 – EXTRAIR CHIKUNGUNYA E ZIKA DE MINAS GERAIS (versão rápida e independente)
# ==============================================================================
# Não depende do notebook 01 e NÃO CRIA TABELAS (não esbarra no limite de 500).
# Faz o ETL direto, com as mesmas regras do artigo:
#   1. Extração: baixa CHIKBRaa e ZIKABRaa do OpenDataSUS (só o que ainda não
#      foi baixado) para o Volume arboviroses_metricas.fontes.
#   2. Tratamento: lê os CSV, remove duplicatas exatas, mantém residentes em MG
#      (código do município começando com 31), ano = ano epidemiológico dos
#      primeiros sintomas (SEM_PRI), período 2022–2026.
#   3. Resultados por doença e ano: notificações, prováveis, confirmados,
#      óbitos, hospitalizados, incidência por 100 mil (população IBGE),
#      pico semanal, sexo, atraso de notificação e testes de qualidade.
#   4. Tempo de cada etapa e um .zip com tudo para baixar.
#
# Uso: Run all. Na primeira vez baixa os arquivos (alguns minutos); depois é rápido.
# ==============================================================================

dbutils.widgets.text("agravos", "chikungunya,zika")
dbutils.widgets.text("ano_inicio", "2022")
dbutils.widgets.text("ano_fim", "2026")
dbutils.widgets.dropdown("baixar_de_novo", "nao", ["nao", "sim"])

import os, time, zipfile, shutil, json
from datetime import datetime
import requests
import pandas as pd
from pyspark.sql import functions as F

try:
    spark.conf.set("spark.sql.ansi.enabled", "false")
except Exception:
    pass

AGRAVOS = [a.strip().lower() for a in dbutils.widgets.get("agravos").split(",") if a.strip()]
ANO_INI = int(dbutils.widgets.get("ano_inicio"))
ANO_FIM = int(dbutils.widgets.get("ano_fim"))
BAIXAR_DE_NOVO = dbutils.widgets.get("baixar_de_novo") == "sim"
UF_COD = "31"  # Minas Gerais
CATALOG = "workspace"

S3 = "https://s3.sa-east-1.amazonaws.com/ckan.saude.gov.br/SINAN"
CFG = {
    # confirmado / descartado (CLASSI_FIN). Chikungunya aceita os dois esquemas do SINAN.
    "chikungunya": {"nome": "Chikungunya", "url": S3 + "/Chikungunya/csv/CHIKBR{yy}.csv.zip",
                    "confirmado": [13, 1], "descartado": [5, 2, 10, 11, 12], "dominio": [1, 2, 5, 8, 10, 11, 12, 13]},
    "zika": {"nome": "Zika", "url": S3 + "/Zikavirus/csv/ZIKABR{yy}.csv.zip",
             "confirmado": [1], "descartado": [2], "dominio": [1, 2, 8]},
    "dengue": {"nome": "Dengue", "url": S3 + "/Dengue/csv/DENGBR{yy}.csv.zip",
               "confirmado": [10, 11, 12], "descartado": [5], "dominio": [5, 8, 10, 11, 12, 13]},
}

# População de MG (IBGE; mesma usada no artigo)
POP_MG = {2022: 20539989, 2023: 20927171, 2024: 21322691, 2025: 21393441, 2026: 21393441}

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.arboviroses_metricas")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.arboviroses_metricas.fontes")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.arboviroses_metricas.arquivos")
FONTES = f"/Volumes/{CATALOG}/arboviroses_metricas/fontes"
OUT_DIR = f"/Volumes/{CATALOG}/arboviroses_metricas/arquivos/chik_zika_mg_{datetime.now():%Y%m%d_%H%M}"
os.makedirs(OUT_DIR, exist_ok=True)

# anos dos arquivos: o ano epidemiológico pode começar no fim de dezembro do ano anterior
ANOS_ARQ = list(range(ANO_INI - 1, ANO_FIM + 1))
TEMPOS = []  # (agravo, etapa, segundos, detalhe)
print(f"Agravos: {AGRAVOS} | período {ANO_INI}–{ANO_FIM} | saída: {OUT_DIR}")

# COMMAND ----------

# DBTITLE 1,1. Extração: baixar e descompactar os arquivos do OpenDataSUS
def baixar(agravo, ano):
    yy = f"{ano % 100:02d}"
    pasta = f"{FONTES}/{agravo}"
    os.makedirs(pasta, exist_ok=True)
    csv = f"{pasta}/{agravo}_{ano}.csv"
    if os.path.exists(csv) and os.path.getsize(csv) > 0 and not BAIXAR_DE_NOVO:
        return csv, "já baixado"
    url = CFG[agravo]["url"].format(yy=yy)
    tmp_zip = f"/tmp/{agravo}_{ano}.zip"
    with requests.get(url, stream=True, timeout=600, headers={"User-Agent": "TCC-arboviroses"}) as r:
        if r.status_code != 200:
            return None, f"HTTP {r.status_code}"
        with open(tmp_zip, "wb") as f:
            for parte in r.iter_content(8 * 1024 * 1024):
                f.write(parte)
    with zipfile.ZipFile(tmp_zip) as z:
        membro = [m for m in z.namelist() if m.lower().endswith(".csv")][0]
        with z.open(membro) as src, open(csv + ".part", "wb") as dst:
            shutil.copyfileobj(src, dst, 8 * 1024 * 1024)
    os.replace(csv + ".part", csv)
    os.remove(tmp_zip)
    return csv, f"baixado ({os.path.getsize(csv) / 1e6:.0f} MB)"


ARQUIVOS = {}
for ag in AGRAVOS:
    t0 = time.perf_counter()
    ARQUIVOS[ag] = []
    for ano in ANOS_ARQ:
        try:
            caminho, st = baixar(ag, ano)
        except Exception as ex:
            caminho, st = None, f"erro: {str(ex)[:200]}"
        print(f"[{ag}] {ano}: {st}")
        if caminho:
            ARQUIVOS[ag].append(caminho)
    TEMPOS.append((ag, "extracao_download", time.perf_counter() - t0, f"{len(ARQUIVOS[ag])} arquivos"))

# COMMAND ----------

# DBTITLE 1,2. Tratamento: leitura, duplicatas, filtro de MG e ano epidemiológico
COLS = ["ID_MN_RESI", "SG_UF", "SEM_PRI", "DT_SIN_PRI", "DT_NOTIFIC", "DT_DIGITA", "NU_ANO",
        "CLASSI_FIN", "EVOLUCAO", "HOSPITALIZ", "CS_SEXO", "DT_OBITO"]


def data(c):
    # try_to_timestamp devolve NULL (sem erro) para datas inválidas
    return F.coalesce(*[F.to_date(F.expr(f"try_to_timestamp({c}, '{fmt}')"))
                        for fmt in ("yyyy-MM-dd", "yyyyMMdd", "dd/MM/yyyy")])


BASES = {}
VOLUME = []
for ag in AGRAVOS:
    if not ARQUIVOS[ag]:
        print(f"[{ag}] nenhum arquivo – pulando.")
        continue
    t0 = time.perf_counter()
    bruto = (spark.read.option("header", "true").option("sep", ",").option("inferSchema", "false")
             .option("encoding", "ISO-8859-1").option("mode", "DROPMALFORMED").csv(ARQUIVOS[ag]))
    for c in COLS:
        if c not in bruto.columns:
            bruto = bruto.withColumn(c, F.lit(None).cast("string"))
    n_bruto = bruto.count()
    t_leitura = time.perf_counter() - t0

    t1 = time.perf_counter()
    mun = F.regexp_replace(F.col("ID_MN_RESI").cast("string"), r"\D", "")
    uf = F.regexp_replace(F.col("SG_UF").cast("string"), r"\D", "")
    base = (bruto.dropDuplicates()
            .withColumn("mun", mun)
            .filter((F.substring("mun", 1, 2) == UF_COD) | ((F.length("mun") < 2) & (uf == UF_COD)))
            .withColumn("dt_sin", data("DT_SIN_PRI"))
            .withColumn("dt_not", data("DT_NOTIFIC"))
            .withColumn("dt_dig", data("DT_DIGITA"))
            .withColumn("sem", F.regexp_replace("SEM_PRI", r"\D", ""))
            .withColumn("ano", F.coalesce(F.when(F.length("sem") == 6, F.substring("sem", 1, 4).cast("int")),
                                          F.year("dt_sin"), F.col("NU_ANO").cast("int")))
            .withColumn("semana", F.when(F.length("sem") == 6, F.substring("sem", 5, 2).cast("int")))
            .withColumn("classi", F.expr("try_cast(CLASSI_FIN as double)").cast("int"))
            .filter(F.col("ano").between(ANO_INI, ANO_FIM))
            .withColumn("confirmado", F.col("classi").isin(CFG[ag]["confirmado"]))
            .withColumn("provavel", ~F.coalesce(F.col("classi").isin(CFG[ag]["descartado"]), F.lit(False)))
            .withColumn("obito", F.col("confirmado") & (F.col("EVOLUCAO").cast("string").isin("2", "2.0")))
            .withColumn("hosp", F.col("HOSPITALIZ").cast("string").isin("1", "1.0"))
            .drop(*[c for c in bruto.columns if c not in COLS]))
    # Silver gravada em Parquet no Volume (o serverless não aceita .cache() e
    # Parquet não conta no limite de 500 tabelas)
    silver_path = f"{FONTES}/silver_{ag}_mg"
    base.write.mode("overwrite").parquet(silver_path)
    base = spark.read.parquet(silver_path)
    n_mg = base.count()
    VOLUME.append({"agravo": CFG[ag]["nome"], "registros_arquivos_brasil": n_bruto,
                   "registros_mg_periodo_sem_duplicatas": n_mg,
                   "pct_retidos": round(100 * n_mg / n_bruto, 2) if n_bruto else None})
    TEMPOS.append((ag, "leitura_bronze", t_leitura, f"{n_bruto} registros"))
    TEMPOS.append((ag, "tratamento_silver", time.perf_counter() - t1, f"{n_mg} registros"))
    BASES[ag] = base
    print(f"[{ag}] {n_bruto:,} registros nos arquivos -> {n_mg:,} em MG ({ANO_INI}–{ANO_FIM})")

# COMMAND ----------

# DBTITLE 1,3. Resultados (Gold): casos, óbitos, incidência, pico, sexo, atraso e qualidade
anual, picos, sexo, atraso, qualidade = [], [], [], [], []
for ag, b in BASES.items():
    nome = CFG[ag]["nome"]
    t0 = time.perf_counter()
    a = (b.groupBy("ano").agg(
            F.count("*").alias("notificacoes"),
            F.sum(F.col("provavel").cast("int")).alias("casos_provaveis"),
            F.sum(F.col("confirmado").cast("int")).alias("casos_confirmados"),
            F.sum(F.col("obito").cast("int")).alias("obitos"),
            F.sum(F.col("hosp").cast("int")).alias("hospitalizados"),
            F.countDistinct(F.when(F.col("provavel"), F.col("mun"))).alias("municipios_com_casos"))
         .orderBy("ano").toPandas())
    a.insert(0, "agravo", nome)
    a["populacao_mg"] = a["ano"].map(POP_MG)
    a["incidencia_100mil"] = (a["casos_provaveis"] / a["populacao_mg"] * 1e5).round(1)
    a["letalidade_pct"] = (100 * a["obitos"] / a["casos_confirmados"].where(a["casos_confirmados"] > 0)).round(2)
    anual.append(a)

    s = (b.filter("provavel and semana is not null").groupBy("ano", "semana").count().toPandas())
    if len(s):
        p = s.loc[s.groupby("ano")["count"].idxmax()].rename(columns={"count": "casos_provaveis_pico"})
        p.insert(0, "agravo", nome)
        picos.append(p)

    x = b.groupBy("ano", "CS_SEXO").count().toPandas()
    x.insert(0, "agravo", nome)
    sexo.append(x)

    d = (b.filter("provavel")
         .withColumn("d_not", F.datediff("dt_not", "dt_sin")).withColumn("d_dig", F.datediff("dt_dig", "dt_not"))
         .groupBy("ano").agg(
             F.expr("percentile_approx(case when d_not between 0 and 365 then d_not end, 0.5)").alias("mediana_dias_sintoma_notificacao"),
             F.expr("percentile_approx(case when d_dig between 0 and 365 then d_dig end, 0.5)").alias("mediana_dias_notificacao_digitacao"))
         .orderBy("ano").toPandas())
    d.insert(0, "agravo", nome)
    atraso.append(d)

    # testes de qualidade (mesma lógica do artigo: % de violação x limite)
    n = b.count()
    def teste(nome_t, desc, viol, limite):
        pct = round(100 * viol / n, 3) if n else 0.0
        qualidade.append({"agravo": nome, "teste": nome_t, "descricao": desc, "registros": n,
                          "violacoes": viol, "pct_violacao": pct, "limite_pct": limite,
                          "status": "APROVADO" if pct <= limite else "ALERTA"})
    teste("data_sintomas_invalida", "DT_SIN_PRI ausente ou inválida", b.filter("dt_sin is null").count(), 1.0)
    teste("data_notificacao_invalida", "DT_NOTIFIC ausente ou inválida", b.filter("dt_not is null").count(), 1.0)
    teste("notificacao_antes_sintomas", "DT_NOTIFIC anterior a DT_SIN_PRI", b.filter("dt_not < dt_sin").count(), 1.0)
    teste("semana_ausente", "SEM_PRI ausente", b.filter("semana is null").count(), 1.0)
    teste("municipio_ausente", "ID_MN_RESI ausente", b.filter("length(mun) < 6").count(), 1.0)
    teste("classificacao_nula", "CLASSI_FIN nula (em investigação)", b.filter("classi is null").count(), 20.0)
    teste("classificacao_fora_dominio", f"CLASSI_FIN fora de {CFG[ag]['dominio']}",
          b.filter(F.col("classi").isNotNull() & ~F.col("classi").isin(CFG[ag]["dominio"])).count(), 2.0)
    teste("sexo_invalido", "CS_SEXO fora de M/F/I", b.filter(~F.coalesce(F.col("CS_SEXO").isin("M", "F", "I"), F.lit(False))).count(), 1.0)
    TEMPOS.append((ag, "gold_resultados", time.perf_counter() - t0, ""))


def salvar(dfs, nome):
    if not dfs:
        print(f"[{nome}] sem dados")
        return None
    df = pd.concat(dfs, ignore_index=True) if isinstance(dfs, list) and isinstance(dfs[0], pd.DataFrame) else pd.DataFrame(dfs)
    df.to_csv(f"{OUT_DIR}/{nome}.csv", index=False, encoding="utf-8-sig")
    print(f"[{nome}] {len(df)} linhas")
    display(df)
    return df


g_vol = salvar(VOLUME, "Z1_volume")
g_anual = salvar(anual, "Z2_casos_incidencia_por_ano")
g_pico = salvar(picos, "Z3_pico_semanal")
g_sexo = salvar(sexo, "Z4_sexo")
g_atraso = salvar(atraso, "Z5_atraso_notificacao")
g_qual = salvar(qualidade, "Z6_testes_qualidade")
g_tempo = salvar([{"agravo": CFG[a]["nome"], "etapa": e, "segundos": round(s, 1), "detalhe": d}
                  for a, e, s, d in TEMPOS], "Z7_tempo_por_etapa")

# COMMAND ----------

# DBTITLE 1,4. Resumo e arquivo .zip para baixar
linhas = [f"RESUMO – {', '.join(CFG[a]['nome'] for a in BASES)} em MG, {ANO_INI}–{ANO_FIM}",
          f"Gerado em {datetime.now():%Y-%m-%d %H:%M}", ""]
for df, titulo in [(g_vol, "Volume"), (g_anual, "Casos e incidência por ano"), (g_pico, "Pico semanal"),
                   (g_atraso, "Atraso (medianas, dias)"), (g_tempo, "Tempo por etapa (s)")]:
    if df is not None:
        linhas += [titulo + ":", df.to_string(index=False), ""]
if g_qual is not None:
    linhas += ["Testes de qualidade (aprovado/alerta/falha):",
               g_qual.groupby(["agravo", "status"]).size().unstack(fill_value=0).to_string(), ""]
RESUMO = "\n".join(linhas)
print(RESUMO)
open(f"{OUT_DIR}/RESUMO.txt", "w", encoding="utf-8").write(RESUMO)

nome_zip = os.path.basename(OUT_DIR) + ".zip"
with zipfile.ZipFile(f"/tmp/{nome_zip}", "w", zipfile.ZIP_DEFLATED) as z:
    for a in sorted(os.listdir(OUT_DIR)):
        z.write(f"{OUT_DIR}/{a}", a)
ZIP = f"{os.path.dirname(OUT_DIR)}/{nome_zip}"
shutil.copy(f"/tmp/{nome_zip}", ZIP)
print("\nARQUIVO PARA BAIXAR:", ZIP)
displayHTML(f"""<div style="font-family:sans-serif;font-size:15px;line-height:1.6">
<b>Pronto:</b> <code>{ZIP}</code><br><br><b>Como baixar:</b><ol>
<li>Menu da esquerda › <b>Catalog</b></li>
<li><b>{CATALOG}</b> › <b>arboviroses_metricas</b> › <b>arquivos</b></li>
<li>Três pontinhos ao lado de <b>{nome_zip}</b> › <b>Download</b></li>
<li>Anexe o .zip na conversa com o Claude</li></ol></div>""")
