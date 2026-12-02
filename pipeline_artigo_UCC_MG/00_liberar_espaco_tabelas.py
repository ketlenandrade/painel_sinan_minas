# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Sobre este notebook
# ==============================================================================
# 00 – LIBERAR ESPAÇO: o workspace atingiu o limite de 500 tabelas
# ==============================================================================
# Erro: QUOTA_EXCEEDED.UC_RESOURCE_QUOTA_EXCEEDED ... (estimated count: 555, limit: 500)
#
# O Databricks Free Edition aceita no máximo 500 tabelas. Cada rodada do pipeline
# num schema novo cria ~60 tabelas, e os experimentos do artigo criaram vários
# schemas de teste (_exp, _esc, _rec, outras UFs, Brasil inteiro).
# Os resultados desses experimentos JÁ estão guardados em
# arboviroses_metricas (pipeline_metrics, execucoes_*) e nos CSV exportados.
#
# Como usar:
#   1. Rode com modo = listar  -> mostra cada schema, quantas tabelas tem e se
#      é sugerido apagar.
#   2. Rode com modo = apagar_sugeridos -> apaga só os schemas marcados.
#
# NUNCA são apagados: dengue_mg (dados e downloads do artigo), chikungunya_raw,
# zika_raw (downloads), chikungunya_mg, zika_mg, arboviroses_metricas (tempos e
# resultados), default e information_schema.
# ==============================================================================

dbutils.widgets.dropdown("modo", "listar", ["listar", "apagar_sugeridos"])
dbutils.widgets.dropdown("incluir_brasil", "nao", ["nao", "sim"])
dbutils.widgets.text("apagar_tambem", "")   # outros schemas, separados por vírgula
dbutils.widgets.text("nao_apagar", "")      # schemas para proteger, separados por vírgula

import re

CATALOG = "workspace"
MODO = dbutils.widgets.get("modo")
INCLUIR_BR = dbutils.widgets.get("incluir_brasil") == "sim"
EXTRA = {s.strip().lower() for s in dbutils.widgets.get("apagar_tambem").split(",") if s.strip()}
PROTEGER_USUARIO = {s.strip().lower() for s in dbutils.widgets.get("nao_apagar").split(",") if s.strip()}

PROTEGIDOS = {"dengue_mg", "chikungunya_raw", "zika_raw", "dengue_raw", "chikungunya_mg", "zika_mg",
              "arboviroses_metricas", "default", "information_schema"} | PROTEGER_USUARIO
UFS = {"ac", "al", "ap", "am", "ba", "ce", "df", "es", "go", "ma", "mt", "ms", "mg", "pa", "pb", "pr",
       "pe", "pi", "rj", "rn", "rs", "ro", "rr", "sc", "sp", "se", "to"}


def motivo(schema):
    s = schema.lower()
    if s in PROTEGIDOS:
        return None
    if s in EXTRA:
        return "pedido no widget apagar_tambem"
    if re.search(r"_(exp|esc|rec|teste|tmp)\w*$", s):
        return "schema de experimento (resultados já estão em arboviroses_metricas)"
    m = re.fullmatch(r"(dengue|chikungunya|zika)_([a-z]{2})", s)
    if m and m.group(2) in UFS and m.group(2) != "mg":
        return f"outra UF ({m.group(2).upper()}) usada só no teste de escalabilidade"
    if INCLUIR_BR and (re.fullmatch(r"(dengue|chikungunya|zika)_br", s) or s == "arboviroses_br"):
        return "Brasil inteiro (TCC) – incompleto; pode ser recriado depois"
    return None


linhas = []
for (schema,) in spark.sql(f"SHOW SCHEMAS IN {CATALOG}").collect():
    try:
        n = spark.sql(f"SHOW TABLES IN {CATALOG}.`{schema}`").filter("isTemporary = false").count()
    except Exception:
        n = 0
    linhas.append((schema, n, motivo(schema) is not None, motivo(schema) or ""))

linhas.sort(key=lambda r: -r[1])
total = sum(r[1] for r in linhas)
liberar = sum(r[1] for r in linhas if r[2])
display(spark.createDataFrame(linhas, "schema string, tabelas long, apagar boolean, motivo string"))
print(f"Total de tabelas no catálogo {CATALOG}: {total} (limite do Free Edition: 500)")
print(f"Apagando os sugeridos: libera {liberar} -> ficam {total - liberar}")
print("Os schemas chikungunya_mg e zika_mg vão precisar de ~120 tabelas no notebook 08.")
if total - liberar + 120 > 500:
    print("ATENÇÃO: ainda não sobra espaço para o 08. Rode de novo com incluir_brasil = sim "
          "ou ponha outros schemas em apagar_tambem.")

# COMMAND ----------

# DBTITLE 1,Apagar (só com modo = apagar_sugeridos)
if MODO != "apagar_sugeridos":
    print("modo = listar: nada foi apagado. Confira a lista acima e rode com modo = apagar_sugeridos.")
else:
    for schema, n, apagar, mot in linhas:
        if not apagar:
            continue
        print(f"Apagando {CATALOG}.{schema} ({n} tabelas) – {mot}")
        spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.`{schema}` CASCADE")
    restantes = sum(spark.sql(f"SHOW TABLES IN {CATALOG}.`{s}`").filter("isTemporary = false").count()
                    for (s,) in spark.sql(f"SHOW SCHEMAS IN {CATALOG}").collect()
                    if s != "information_schema")
    print(f"\nPronto. Tabelas agora: {restantes} de 500.")