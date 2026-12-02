# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Sobre este notebook
# ==============================================================================
# 02 – EXECUTAR OS EXPERIMENTOS DO ARTIGO
# ==============================================================================
# Roda o notebook 01_pipeline_arboviroses várias vezes, com parâmetros
# controlados, e registra cada execução. As métricas de tempo de cada camada são
# gravadas pelo próprio pipeline em arboviroses_metricas.pipeline_metrics, já
# etiquetadas com experimento / configuração / repetição / aquecimento.
#
# Planos disponíveis (widget "plano"):
#   custo_modos          Custo por modo de execução, com repetições:
#                        verificação sem mudança na fonte (custo diário do
#                        hash/ETag), atualização incremental de 1 ano,
#                        reprocessamento completo e somente Gold.
#   escalabilidade_anos  Tempo x tamanho da entrada: 3, 5, 8 e 11 arquivos anuais.
#   escalabilidade_uf    Tempo x UF (estados de tamanhos diferentes).
#   granularidade        Custo de agregar por UF/município x ano/semana/dia.
#   doencas              Dengue, chikungunya e zika para a UF (resultados do artigo).
#   sensibilidade        Grade de parâmetros das regras de alerta (resultados).
#   recursos             Mesma carga em clusters de tamanhos diferentes (0 = nó
#                        único, 1, 2, 4, 8 workers): escalabilidade forte e,
#                        opcionalmente, fraca. Cada execução sobe um cluster novo
#                        pela API de Jobs. Exige permissão para criar clusters
#                        clássicos; em workspace só serverless (ex.: Free Edition)
#                        este plano avisa e para.
#
# Protocolo dos planos de TEMPO (custo_modos, escalabilidade_*):
#   * cada configuração começa com N_AQUECIMENTO execuções descartadas
#     (cache de disco do Spark/Delta, JIT, primeira leitura dos arquivos);
#   * depois as N_REPETICOES válidas de TODAS as configurações são sorteadas e
#     intercaladas (semente fixa), para que a variação do ambiente ao longo do
#     tempo não se confunda com o efeito da configuração;
#   * rodam em schemas separados (sufixo _exp/_esc), sem tocar nas tabelas do
#     artigo, com usar_cache_ibge = sim e exportar_csv = nao.
#
# Comece com modo = planejar: o notebook só lista as execuções e o total.
# ==============================================================================

dbutils.widgets.dropdown(
    "plano", "custo_modos",
    ["custo_modos", "escalabilidade_anos", "escalabilidade_uf", "granularidade",
     "doencas", "sensibilidade", "recursos"]
)
dbutils.widgets.dropdown("modo", "planejar", ["planejar", "executar"])
dbutils.widgets.text("n_repeticoes", "20")
dbutils.widgets.text("n_aquecimento", "2")
dbutils.widgets.text("semente", "20261023")
dbutils.widgets.text("caminho_pipeline", "./01_pipeline_arboviroses")
dbutils.widgets.text("nome_experimento", "")
dbutils.widgets.text("uf", "MG")
dbutils.widgets.text("ufs_escalabilidade", "AC,GO,MG,SP")
dbutils.widgets.text("anos_escalabilidade", "2024,2022,2019,2016")
dbutils.widgets.text("agravos", "dengue,chikungunya,zika")
dbutils.widgets.text("anos_epidemicos", "2019,2024")
dbutils.widgets.text("ano_incremental", "2026")
# Rodar só algumas configurações do plano (vazio = todas). Ex.: no custo_modos,
# "verificacao_sem_mudanca" mede só a checagem da fonte, que leva poucos minutos.
dbutils.widgets.text("somente_configuracoes", "")
# Schema do plano custo_modos: "exp" (padrão, isolado) ou vazio = produção
# (dengue_mg). Para medir só a verificação da fonte, vazio evita ter de criar o
# schema isolado (uma execução completa).
dbutils.widgets.text("sufixo_custo", "exp")
# Plano "recursos"
dbutils.widgets.text("workers", "0,1,2,4,8")
dbutils.widgets.text("tipo_no", "")          # vazio = escolhe um nó de 4+ núcleos e 16+ GB
dbutils.widgets.text("versao_spark", "")     # vazio = LTS mais recente
dbutils.widgets.dropdown("escala_fraca", "nao", ["nao", "sim"])

PLANO = dbutils.widgets.get("plano")
EXECUTAR = dbutils.widgets.get("modo") == "executar"
N_REP = max(1, int(dbutils.widgets.get("n_repeticoes") or 20))
N_AQUEC = max(0, int(dbutils.widgets.get("n_aquecimento") or 2))
SEMENTE = int(dbutils.widgets.get("semente") or 20261023)
CAMINHO_PIPELINE = dbutils.widgets.get("caminho_pipeline").strip()
UF = dbutils.widgets.get("uf").strip().upper() or "MG"
UFS_ESC = [u.strip().upper() for u in dbutils.widgets.get("ufs_escalabilidade").split(",") if u.strip()]
ANOS_ESC = [int(a) for a in dbutils.widgets.get("anos_escalabilidade").replace(" ", "").split(",") if a.isdigit()]
AGRAVOS = [a.strip().lower() for a in dbutils.widgets.get("agravos").split(",") if a.strip()]
ANOS_EPIDEMICOS = dbutils.widgets.get("anos_epidemicos").replace(" ", "")
ANO_INCREMENTAL = dbutils.widgets.get("ano_incremental").strip()
WORKERS = [int(w) for w in dbutils.widgets.get("workers").replace(" ", "").split(",") if w.isdigit()]
TIPO_NO = dbutils.widgets.get("tipo_no").strip()
VERSAO_SPARK = dbutils.widgets.get("versao_spark").strip()
ESCALA_FRACA = dbutils.widgets.get("escala_fraca") == "sim"

# Nome do experimento: etiqueta gravada nas métricas. Rodar o mesmo plano de novo
# com outro nome (ex.: custo_modos_v2) permite comparar rodadas.
NOME_EXPERIMENTO = dbutils.widgets.get("nome_experimento").strip() or PLANO


# Tempo máximo de cada execução do pipeline. Com 0 ("sem limite") o serverless
# pode encerrar a execução filha em ~1 h; um limite explícito e alto evita isso.
TIMEOUT_S = 8 * 3600

# COMMAND ----------

# DBTITLE 1,Valores padrão de TODOS os widgets do pipeline
# Cada execução recebe o dicionário completo: nenhum parâmetro fica herdado de
# uma rodada anterior ou do último valor digitado no widget.
PADRAO_PIPELINE = {
    "forcar_reprocessamento": "nao",
    "modo_execucao": "completo",
    "semanas_consecutivas": "2",
    "anos_excluidos_canal": "",
    "rotulo_execucao": "base",
    "ano_inicio_analise": "2022",
    "data_disponibilidade": "DT_DIGITA",
    "remover_duplicados_sinan": "nao",
    "exportar_microdados": "nao",
    "excluir_chikungunya": "nao",
    "agravo": "dengue",
    "uf": UF,
    "ano_inicio_fonte": "2016",
    "sufixo_schema": "",
    "usar_cache_ibge": "sim",
    "simular_ano_alterado": "",
    "benchmark_granularidade": "nao",
    "repeticoes_benchmark": str(N_REP),
    "exportar_csv": "nao",
    "experimento": "",
    "configuracao": "",
    "repeticao": "",
    "aquecimento": "nao",
    "simular_falha": "",
    "simular_falha_ano": "2026",
}

# Planos de tempo: schema separado, sem exportar, com cache do IBGE
TEMPO = {"exportar_csv": "nao", "usar_cache_ibge": "sim"}

# COMMAND ----------

# DBTITLE 1,Montagem do plano
import random

CATALOGOS = [r[0] for r in spark.sql("SHOW CATALOGS").collect()]
CATALOG = next((c for c in CATALOGOS if c.lower() in {"workspace", "main"}), None) or next(
    c for c in CATALOGOS if c.lower() not in {"hive_metastore", "system", "samples"}
)


def silver_existe(agravo, uf, sufixo=""):
    base = f"{agravo}_{uf.lower()}"
    schema = base + (f"_{sufixo}" if sufixo else "")
    return spark.catalog.tableExists(f"{CATALOG}.{schema}.silver_{base}")


def plano_de_tempo(configs, preparar=None):
    """configs: {nome_configuracao: {widget: valor}}.
    preparar: execuções de preparação (criam os schemas), não analisadas.
    Devolve a lista de execuções: preparação, aquecimentos (por configuração, em
    ordem fixa) e repetições válidas sorteadas entre todas as configurações."""
    execucoes = []
    for nome, args in (preparar or {}).items():
        execucoes.append({"configuracao": f"preparacao_{nome}", "repeticao": -1,
                          "aquecimento": True, "args": args})
    for nome, args in configs.items():
        for r in range(N_AQUEC):
            execucoes.append({"configuracao": nome, "repeticao": -(r + 1),
                              "aquecimento": True, "args": args})
    validas = [
        {"configuracao": nome, "repeticao": r, "aquecimento": False, "args": args}
        for nome, args in configs.items() for r in range(1, N_REP + 1)
    ]
    random.Random(SEMENTE).shuffle(validas)
    return execucoes + validas


def plano_unico(configs):
    """Uma execução por configuração, na ordem dada (planos de resultado)."""
    return [{"configuracao": nome, "repeticao": 1, "aquecimento": False, "args": args}
            for nome, args in configs.items()]


if PLANO == "custo_modos":
    _suf = dbutils.widgets.get("sufixo_custo").strip()
    exp = {**TEMPO, "agravo": "dengue", "uf": UF, "sufixo_schema": _suf}
    configs = {
        # fonte sem mudança: verifica ETag/SHA-256 e encerra (custo diário)
        "verificacao_sem_mudanca": {**exp},
        # só o arquivo do ano corrente mudou (atualização semanal do OpenDataSUS)
        "incremental_1_ano": {**exp, "simular_ano_alterado": ANO_INCREMENTAL},
        # reconstrução de todos os anos
        "completo_forcado": {**exp, "forcar_reprocessamento": "sim"},
        # só a Gold (rodadas de análise de sensibilidade)
        "somente_gold": {**exp, "modo_execucao": "somente_gold"},
    }
    PLANO_EXEC = plano_de_tempo(
        configs,
        preparar=None if silver_existe("dengue", UF, _suf) else
        {"schema_exp": {**exp, "forcar_reprocessamento": "sim"}},
    )

elif PLANO == "escalabilidade_anos":
    configs = {}
    for ano in ANOS_ESC:
        n = 2026 - ano + 1
        configs[f"{n:02d}_anos_{ano}_2026"] = {
            **TEMPO, "agravo": "dengue", "uf": UF, "sufixo_schema": "esc",
            "forcar_reprocessamento": "sim",
            "ano_inicio_fonte": str(ano),
            # a Gold também cresce com a entrada
            "ano_inicio_analise": str(ano),
        }
    PLANO_EXEC = plano_de_tempo(configs)

elif PLANO == "escalabilidade_uf":
    configs = {
        f"uf_{uf}": {**TEMPO, "agravo": "dengue", "uf": uf, "sufixo_schema": "exp",
                     "forcar_reprocessamento": "sim"}
        for uf in UFS_ESC
    }
    PLANO_EXEC = plano_de_tempo(configs)

elif PLANO == "granularidade":
    configs, preparar = {}, {}
    for uf in UFS_ESC:
        base = {**TEMPO, "agravo": "dengue", "uf": uf, "sufixo_schema": "exp"}
        if not silver_existe("dengue", uf, "exp"):
            preparar[f"uf_{uf}"] = {**base, "forcar_reprocessamento": "sim"}
        # uma execução por UF; as repetições acontecem DENTRO do benchmark
        configs[f"granularidade_{uf}"] = {
            **base, "modo_execucao": "somente_gold",
            "benchmark_granularidade": "sim", "repeticoes_benchmark": str(N_REP),
        }
    PLANO_EXEC = (
        [{"configuracao": f"preparacao_{k}", "repeticao": -1, "aquecimento": True, "args": v}
         for k, v in preparar.items()]
        + plano_unico(configs)
    )

elif PLANO == "doencas":
    # Tabelas de produção (sem sufixo) de cada agravo, com exportação dos CSV.
    # Agravo que ainda não tem Silver: modo completo (baixa e processa tudo).
    # Agravo que já tem: somente_gold. No modo completo sem mudança na fonte o
    # pipeline encerraria cedo (NO_UPDATE) e não exportaria os CSV. Para
    # incorporar uma versão nova da fonte, rode antes o 01 no modo completo.
    configs = {
        f"{agravo}_{UF.lower()}": {
            "agravo": agravo, "uf": UF, "usar_cache_ibge": "sim",
            "modo_execucao": "somente_gold" if silver_existe(agravo, UF) else "completo",
            "exportar_csv": "sim", "rotulo_execucao": f"{agravo}_base",
        }
        for agravo in AGRAVOS
    }
    PLANO_EXEC = plano_unico(configs)

elif PLANO == "sensibilidade":
    # Dengue na UF (produção), só a Gold, exportando uma pasta por rodada.
    s = {"agravo": "dengue", "uf": UF, "modo_execucao": "somente_gold",
         "usar_cache_ibge": "sim", "exportar_csv": "sim"}
    configs = {
        "base": {**s, "rotulo_execucao": "base"},
        "cons1": {**s, "semanas_consecutivas": "1", "rotulo_execucao": "cons1"},
        "cons3": {**s, "semanas_consecutivas": "3", "rotulo_execucao": "cons3"},
        "sem_epidemicos": {**s, "anos_excluidos_canal": ANOS_EPIDEMICOS, "rotulo_execucao": "sem_epidemicos"},
        "cons1_sem_epidemicos": {**s, "semanas_consecutivas": "1", "anos_excluidos_canal": ANOS_EPIDEMICOS,
                                 "rotulo_execucao": "cons1_sem_epidemicos"},
        "cons3_sem_epidemicos": {**s, "semanas_consecutivas": "3", "anos_excluidos_canal": ANOS_EPIDEMICOS,
                                 "rotulo_execucao": "cons3_sem_epidemicos"},
        "data_notificacao": {**s, "data_disponibilidade": "DT_NOTIFIC", "rotulo_execucao": "data_notificacao"},
        "sem_duplicados_sinan": {**s, "remover_duplicados_sinan": "sim", "rotulo_execucao": "sem_duplicados_sinan"},
        "sem_chikungunya": {**s, "excluir_chikungunya": "sim", "rotulo_execucao": "sem_chikungunya"},
        # a última rodada deixa as tabelas Gold de novo com os parâmetros-base
        "restaurar_base": {**s, "rotulo_execucao": "base"},
    }
    PLANO_EXEC = plano_unico(configs)

elif PLANO == "recursos":
    # Escalabilidade forte: os mesmos 11 anos em clusters cada vez maiores.
    # Escalabilidade fraca (escala_fraca = sim): a entrada cresce junto com o
    # cluster (mais workers, mais anos de arquivos).
    anos_por_tamanho = dict(zip(sorted(WORKERS), sorted(ANOS_ESC, reverse=True)))
    configs = {}
    for w in WORKERS:
        args = {**TEMPO, "agravo": "dengue", "uf": UF, "sufixo_schema": "rec",
                "forcar_reprocessamento": "sim", "_workers": w}
        nome = f"workers_{w:02d}"
        if ESCALA_FRACA:
            ano = anos_por_tamanho.get(w, 2016)
            args.update(ano_inicio_fonte=str(ano), ano_inicio_analise=str(ano))
            nome += f"_anos_{ano}_2026"
        configs[nome] = args
    PLANO_EXEC = plano_de_tempo(configs)

else:
    raise ValueError(f"Plano desconhecido: {PLANO}")

_somente = {c.strip() for c in dbutils.widgets.get("somente_configuracoes").split(",") if c.strip()}
if _somente:
    PLANO_EXEC = [e for e in PLANO_EXEC
                  if any(e["configuracao"] == c or e["configuracao"].endswith(c) for c in _somente)
                  or (e["configuracao"].startswith("preparacao") and not silver_existe(
                      e["args"].get("agravo", "dengue"), e["args"].get("uf", UF), e["args"].get("sufixo_schema", "")))]
n_aq = sum(1 for e in PLANO_EXEC if e["aquecimento"])
print(f"Plano: {PLANO} | experimento: {NOME_EXPERIMENTO}")
print(f"Execuções: {len(PLANO_EXEC)} ({n_aq} de preparação/aquecimento, {len(PLANO_EXEC) - n_aq} válidas)")
display(spark.createDataFrame(
    [(i + 1, e["configuracao"], e["repeticao"], e["aquecimento"],
      ", ".join(f"{k}={v}" for k, v in sorted(e["args"].items())))
     for i, e in enumerate(PLANO_EXEC)],
    "ordem int, configuracao string, repeticao int, aquecimento boolean, parametros string"
))

# COMMAND ----------

# DBTITLE 1,Execução
import os
import json
import time
from datetime import datetime, timezone

LOG_TABLE = f"{CATALOG}.arboviroses_metricas.execucoes_experimento"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.arboviroses_metricas")


def _motivo_do_erro(ex):
    """O erro do dbutils.notebook.run começa com uma pilha Java genérica
    (WorkflowException / NotebookExecutionException); o motivo real vem depois de
    'FAILED:' ou na última exceção Python citada. Devolve esse trecho."""
    texto = str(ex)
    for marca in ("FAILED:", "Exception:", "Error:"):
        k = texto.rfind(marca)
        if k >= 0 and marca != "FAILED:":
            inicio = texto.rfind("\n", 0, k) + 1
            return texto[inicio:inicio + 2000].strip()
        if k >= 0:
            return texto[k:k + 2000].strip()
    return texto[-2000:].strip()


def caminho_absoluto(caminho):
    if caminho.startswith("/"):
        return caminho
    atual = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    return os.path.normpath(os.path.join(os.path.dirname(atual), caminho))


def executar_em_cluster(args, workers):
    """Sobe um cluster com `workers` workers (0 = nó único), roda o pipeline nele
    como job avulso e devolve a saída do notebook. O tempo de subida do cluster
    não entra nas métricas do pipeline (ele mede a partir do próprio início)."""
    from datetime import timedelta
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service import compute, jobs

    w = WorkspaceClient()
    versao = VERSAO_SPARK or w.clusters.select_spark_version(latest=True, long_term_support=True)
    no = TIPO_NO or w.clusters.select_node_type(local_disk=True, min_cores=4, min_memory_gb=16)
    conf, tags = {}, {}
    if workers == 0:
        conf = {"spark.databricks.cluster.profile": "singleNode", "spark.master": "local[*]"}
        tags = {"ResourceClass": "SingleNode"}
    cluster = compute.ClusterSpec(
        spark_version=versao, node_type_id=no, num_workers=workers, spark_conf=conf, custom_tags=tags,
        data_security_mode=compute.DataSecurityMode.SINGLE_USER,
        single_user_name=w.current_user.me().user_name,
    )
    execucao = w.jobs.submit(
        run_name=f"arboviroses_{NOME_EXPERIMENTO}_{workers}w",
        tasks=[jobs.SubmitTask(
            task_key="pipeline",
            notebook_task=jobs.NotebookTask(notebook_path=caminho_absoluto(CAMINHO_PIPELINE), base_parameters=args),
            new_cluster=cluster,
        )],
    ).result(timeout=timedelta(hours=8))
    saida = w.jobs.get_run_output(execucao.tasks[0].run_id)
    return saida.notebook_output.result if saida.notebook_output else None


def registrar_execucao(linha):
    (
        spark.createDataFrame(
            [linha],
            "experimento string, plano string, configuracao string, repeticao int, "
            "aquecimento boolean, ordem int, parametros string, status string, "
            "run_id string, schema_analise string, duracao_parede_s double, "
            "inicio timestamp, erro string"
        )
        .write.format("delta").mode("append").option("mergeSchema", "true")
        .saveAsTable(LOG_TABLE)
    )


if not EXECUTAR:
    print("modo = planejar: nada foi executado. Mude o widget 'modo' para 'executar'.")
else:
    falhas, seguidas = 0, 0
    for ordem, e in enumerate(PLANO_EXEC, start=1):
        workers = e["args"].get("_workers")
        args = {
            **PADRAO_PIPELINE,
            **{k: v for k, v in e["args"].items() if k != "_workers"},
            "experimento": NOME_EXPERIMENTO,
            "configuracao": e["configuracao"],
            "repeticao": str(e["repeticao"]),
            "aquecimento": "sim" if e["aquecimento"] else "nao",
        }
        args = {k: str(v) for k, v in args.items()}
        inicio = datetime.now(timezone.utc)
        t0 = time.perf_counter()
        status, run_id, schema, erro = "ERRO", None, None, None
        try:
            if workers is None:
                saida = dbutils.notebook.run(CAMINHO_PIPELINE, TIMEOUT_S, args)
            else:
                saida = executar_em_cluster(args, int(workers))
            try:
                info = json.loads(saida)
                status, run_id, schema = info.get("status"), info.get("run_id"), info.get("schema")
            except Exception:
                status = str(saida)[:50]
        except Exception as ex:
            falhas += 1
            erro = _motivo_do_erro(ex)
            if workers is not None and ordem == 1:
                print("O primeiro cluster não pôde ser criado. Se o workspace for só serverless "
                      "(ex.: Databricks Free Edition), o plano 'recursos' não se aplica: use o "
                      "notebook 05 (linha de base) e declare no artigo que o compute é serverless.\n"
                      f"Erro: {erro[:500]}")
                registrar_execucao((
                    NOME_EXPERIMENTO, PLANO, e["configuracao"], int(e["repeticao"]), bool(e["aquecimento"]),
                    ordem, json.dumps(e["args"], ensure_ascii=False, sort_keys=True), "ERRO",
                    None, None, float(time.perf_counter() - t0), inicio, erro,
                ))
                break
        dur = time.perf_counter() - t0
        registrar_execucao((
            NOME_EXPERIMENTO, PLANO, e["configuracao"], int(e["repeticao"]), bool(e["aquecimento"]),
            ordem, json.dumps(e["args"], ensure_ascii=False, sort_keys=True), status,
            run_id, schema, float(dur), inicio, erro,
        ))
        print(f"[{ordem:>3}/{len(PLANO_EXEC)}] {e['configuracao']:<28} rep {e['repeticao']:>3} "
              f"{'(aquec.)' if e['aquecimento'] else '        '} {status:<10} {dur:8.1f}s"
              + (f"\n        MOTIVO: {erro[:1500]}" if erro else ""))
        seguidas = seguidas + 1 if erro else 0
        if erro and (e["configuracao"].startswith("preparacao") or seguidas >= 3):
            print("\nInterrompido: " + ("a preparação do schema falhou" if e["configuracao"].startswith("preparacao")
                                        else "3 falhas seguidas") + ", as próximas execuções falhariam do mesmo jeito.\n"
                  "Para ver o erro completo, abra o link 'Notebook job' que aparece acima na saída desta "
                  "célula, ou rode o 01 direto com os mesmos widgets (os parâmetros estão no log).")
            break
    print(f"\nConcluído. Falhas: {falhas}. Log em {LOG_TABLE}.")

# COMMAND ----------

# DBTITLE 1,Resumo rápido do experimento (análise completa no notebook 03)
from pyspark.sql import functions as F

METRICS_TABLE = f"{CATALOG}.arboviroses_metricas.pipeline_metrics"
if spark.catalog.tableExists(METRICS_TABLE):
    display(
        spark.table(METRICS_TABLE)
        .filter((F.col("experimento") == NOME_EXPERIMENTO) & ~F.col("aquecimento"))
        .groupBy("configuracao", "camada")
        .agg(
            F.count("*").alias("n"),
            F.round(F.avg("duracao_segundos"), 2).alias("media_s"),
            F.round(F.stddev("duracao_segundos"), 2).alias("dp_s"),
            F.round(F.percentile_approx("duracao_segundos", 0.5), 2).alias("mediana_s"),
            F.round(F.min("duracao_segundos"), 2).alias("min_s"),
            F.round(F.max("duracao_segundos"), 2).alias("max_s"),
        )
        .orderBy("configuracao", "camada")
    )