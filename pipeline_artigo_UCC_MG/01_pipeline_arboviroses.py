# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Parâmetro: forçar reprocessamento manual
# ==============================================================================
# PIPELINE ETL DE ARBOVIROSES (DENGUE, CHIKUNGUNYA, ZIKA) POR UF
# (SINAN / OpenDataSUS) – notebook versão 10
# ==============================================================================
# Fonte : Notificações de dengue (SINAN), OpenDataSUS / Ministério da Saúde,
#         arquivos anuais DENGBRyy / CHIKBRyy / ZIKABRyy.csv.zip (widget
#         "agravo"). Período analisado: 2022-2026
#         (2016-2021 só como histórico de referência do canal endêmico).
# Camadas: Bronze (arquivo bruto) -> Silver (limpo e padronizado, MG por local
#         de residência) -> Gold (tabelas analíticas em Delta Lake).
# Núcleo analítico:
#   1. Canal endêmico e avaliação de regras de alerta (seções 39.4-39.5)
#   2. Alertas com a informação disponível na época, com e sem NOWCASTING do
#      atraso de notificação (seções 39.5b-39.5c)
#   3. Perfil clínico e fatores de risco (seção 32.4)
#   4. Qualidade: completude, testes automatizados e linhagem (39.6, 39.8, 41b)
#   5. Custo computacional: tempo real por camada (verificação da fonte,
#      Bronze, Silver, IBGE, Gold, manutenção) e benchmark por granularidade
#      (UF/município x ano/semana/dia), gravados numa tabela única de métricas
#      (arboviroses_metricas.pipeline_metrics) para as repetições do artigo.
#
# Novidades da versão 10 (pedidos dos revisores):
#   * widgets agravo (dengue/chikungunya/zika) e uf (qualquer UF);
#   * widgets de experimento (experimento, configuracao, repeticao,
#     aquecimento) que etiquetam as métricas de tempo;
#   * cronômetros separados: a API do IBGE e o OPTIMIZE não contaminam mais
#     o tempo da Gold; o download/checagem da fonte tem métrica própria;
#   * usar_cache_ibge, simular_ano_alterado, benchmark_granularidade,
#     exportar_csv, ano_inicio_fonte e sufixo_schema para os experimentos;
#   * IC 95% de Wilson nas métricas de alerta e coluna entra_avaliacao;
#   * distribuição de CLASSI_FIN por ano (conferência da codificação).
# ==============================================================================

# ==============================================================================
# WIDGET: FORÇAR REPROCESSAMENTO
# ==============================================================================
# Por padrão, o pipeline só reprocessa Bronze/Silver/Gold quando detecta que
# a fonte oficial do SINAN mudou (ver seção 9, mais adiante). Se nada mudou,
# o notebook chama dbutils.notebook.exit('NO_UPDATE') e todas as células
# seguintes aparecem como "Command skipped" — é o comportamento esperado,
# não um erro.
#
# Para forçar uma atualização completa mesmo sem mudança na fonte (ex.: para
# testar), mude este widget para "sim" antes de rodar o notebook.
# ==============================================================================

dbutils.widgets.dropdown("forcar_reprocessamento", "nao", ["sim", "nao"])

# ------------------------------------------------------------------------------
# Widgets para as RODADAS DE ANÁLISE do artigo (não precisam de reprocessar
# Bronze/Silver):
#   modo_execucao          : "completo" (padrão) ou "somente_gold". No modo
#                            somente_gold o pipeline NÃO consulta nem baixa a
#                            fonte e NÃO regrava Bronze/Silver: lê a Silver já
#                            pronta e recalcula só a Gold (rápido).
#   semanas_consecutivas   : 1, 2 ou 3 semanas seguidas acima do limite para
#                            disparar o alerta (análise de sensibilidade).
#   anos_excluidos_canal   : anos epidêmicos a tirar do histórico do canal,
#                            separados por vírgula (ex.: "2019,2024"). Vazio =
#                            nenhum.
#   rotulo_execucao        : nome da pasta onde os resultados serão exportados
#                            em CSV (ex.: "base", "cons1", "sem_epidemicos").
# ------------------------------------------------------------------------------
dbutils.widgets.dropdown("modo_execucao", "completo", ["completo", "somente_gold"])
dbutils.widgets.dropdown("semanas_consecutivas", "2", ["1", "2", "3"])
dbutils.widgets.text("anos_excluidos_canal", "")
dbutils.widgets.text("rotulo_execucao", "base")
# Primeiro ano que entra nos RESULTADOS (tabelas Gold, avaliação, artigo).
# Os anos anteriores (a partir de START_YEAR) são carregados só como HISTÓRICO
# de referência do canal endêmico. Padrão 2022 = período prometido no projeto.
dbutils.widgets.text("ano_inicio_analise", "2022")
# Data que define quando um caso "passa a existir" para a vigilância nas
# análises em tempo real e no nowcasting: DT_DIGITA (data de digitação no
# SINAN, mais fiel à disponibilidade do dado) ou DT_NOTIFIC.
dbutils.widgets.dropdown("data_disponibilidade", "DT_DIGITA", ["DT_DIGITA", "DT_NOTIFIC"])
# Remover (sim) ou manter (nao) os registros que o próprio SINAN marca como
# duplicados (NDUPLIC_N = 1). Padrão "nao": mantém a mesma regra do painel
# oficial, o que facilita a validação externa.
dbutils.widgets.dropdown("remover_duplicados_sinan", "nao", ["nao", "sim"])
dbutils.widgets.dropdown("exportar_microdados", "nao", ["nao", "sim"])
# Regra de caso provável. "nao" = igual ao painel oficial do Ministério da Saúde
# (notificados, exceto descartados, CLASSI_FIN 5). "sim" = exclui também os
# classificados como chikungunya (CLASSI_FIN 13).
dbutils.widgets.dropdown("excluir_chikungunya", "nao", ["nao", "sim"])

# ------------------------------------------------------------------------------
# Widgets novos (versão 10)
#   agravo                 : dengue, chikungunya ou zika. Cada agravo + UF tem
#                            o seu schema (dengue_mg, chikungunya_mg, zika_mg...).
#   uf                     : sigla da UF analisada (MG, SP, GO...).
#   ano_inicio_fonte       : primeiro arquivo anual carregado (padrão 2016).
#                            Usado no experimento de escalabilidade.
#   sufixo_schema          : vazio = schema de produção. Use "exp", "esc"... para
#                            rodar experimentos sem tocar nas tabelas do artigo.
#   usar_cache_ibge        : "sim" (padrão) reaproveita a dimensão de população já
#                            gravada, se ela cobrir todos os anos, sem chamar a API
#                            do IBGE (que costuma ficar fora do ar). Use "nao" só
#                            quando quiser baixar estimativas novas do IBGE.
#   simular_ano_alterado   : ex. "2026". Faz o pipeline agir como se só esse ano
#                            tivesse mudado na fonte (atualização incremental),
#                            sem precisar esperar a publicação do OpenDataSUS.
#   benchmark_granularidade: "sim" mede, ao final, o tempo de agregar os dados
#                            por UF/município x ano/semana/dia.
#   repeticoes_benchmark   : quantas vezes repetir cada nível do benchmark.
#   exportar_csv           : "nao" nas repetições de tempo (não sobrescreve os
#                            CSV do artigo nem gasta tempo exportando).
#   experimento, configuracao, repeticao, aquecimento: etiquetas gravadas junto
#                            com cada métrica de tempo (preenchidas pelo
#                            notebook 02_executar_experimentos).
# ------------------------------------------------------------------------------
dbutils.widgets.dropdown("agravo", "dengue", ["dengue", "chikungunya", "zika"])
dbutils.widgets.text("uf", "MG")
dbutils.widgets.text("ano_inicio_fonte", "2016")
dbutils.widgets.text("sufixo_schema", "")
dbutils.widgets.dropdown("usar_cache_ibge", "sim", ["sim", "nao"])
dbutils.widgets.text("simular_ano_alterado", "")
dbutils.widgets.dropdown("benchmark_granularidade", "nao", ["nao", "sim"])
dbutils.widgets.text("repeticoes_benchmark", "10")
dbutils.widgets.dropdown("exportar_csv", "sim", ["sim", "nao"])
dbutils.widgets.text("experimento", "")
dbutils.widgets.text("configuracao", "")
dbutils.widgets.text("repeticao", "")
dbutils.widgets.dropdown("aquecimento", "nao", ["nao", "sim"])
# Teste de auditabilidade (notebook 04): injeta uma falha na fonte de UM ano para
# provar que o pipeline rejeita a entrada ruim e mantém a versão anterior intacta.
# Só é aceito com sufixo_schema preenchido (nunca no schema de produção).
dbutils.widgets.dropdown(
    "simular_falha", "",
    ["", "rede", "zip_truncado", "zip_invalido", "csv_vazio", "download_interrompido"],
)
dbutils.widgets.text("simular_falha_ano", "2026")

FORCAR_REPROCESSAMENTO = dbutils.widgets.get("forcar_reprocessamento") == "sim"
SOMENTE_GOLD = dbutils.widgets.get("modo_execucao") == "somente_gold"
ANO_INICIO_ANALISE = int(dbutils.widgets.get("ano_inicio_analise").strip() or 2022)
DATA_DISPONIBILIDADE = dbutils.widgets.get("data_disponibilidade")
REMOVER_DUPLICADOS_SINAN = dbutils.widgets.get("remover_duplicados_sinan") == "sim"
EXPORTAR_MICRODADOS = dbutils.widgets.get("exportar_microdados") == "sim"
EXCLUIR_CHIKUNGUNYA = dbutils.widgets.get("excluir_chikungunya") == "sim"
ROTULO_EXECUCAO = (
    "".join(c for c in dbutils.widgets.get("rotulo_execucao").strip() if c.isalnum() or c in "-_")
    or "base"
)

# ------------------------------------------------------------------------------
# Agravo: pasta e prefixo do arquivo no OpenDataSUS e codificação de CLASSI_FIN.
#   URL: https://s3.sa-east-1.amazonaws.com/ckan.saude.gov.br/SINAN/<pasta>/csv/
#        <prefixo>BR<aa>.csv.zip
# Dengue e chikungunya são notificadas no Sinan Online (mesma ficha): 5 =
# descartado, 8 = inconclusivo, 10/11/12 = dengue, 13 = chikungunya. O
# dicionário publicado para chikungunya também lista 1 = confirmado e
# 2 = descartado; os dois esquemas são aceitos. Zika: 1 = confirmado,
# 2 = descartado, 8 = inconclusivo.
# CONFIRA a tabela gold_<agravo>_distribuicao_classificacao depois da primeira
# rodada: ela mostra quais códigos aparecem de fato em cada arquivo anual.
# ------------------------------------------------------------------------------
AGRAVOS = {
    "dengue": {
        "nome": "Dengue", "pasta": "Dengue", "prefixo": "DENG",
        "confirmado": (10, 11, 12), "descartado": (5,),
        "nao_provavel": (5, 13) if EXCLUIR_CHIKUNGUNYA else (5,),
        "dominio": (5, 8, 10, 11, 12, 13),
        "rotulos": {5: "Descartado", 8: "Inconclusivo", 10: "Dengue",
                    11: "Dengue com sinais de alarme", 12: "Dengue grave",
                    13: "Chikungunya"},
    },
    "chikungunya": {
        "nome": "Chikungunya", "pasta": "Chikungunya", "prefixo": "CHIK",
        "confirmado": (13, 1), "descartado": (5, 2),
        # classificado como dengue (10/11/12) também não é chikungunya provável
        "nao_provavel": (5, 2, 10, 11, 12),
        "dominio": (1, 2, 5, 8, 10, 11, 12, 13),
        "rotulos": {1: "Chikungunya", 2: "Descartado", 5: "Descartado",
                    8: "Inconclusivo", 10: "Dengue",
                    11: "Dengue com sinais de alarme", 12: "Dengue grave",
                    13: "Chikungunya"},
    },
    "zika": {
        "nome": "Zika", "pasta": "Zikavirus", "prefixo": "ZIKA",
        "confirmado": (1,), "descartado": (2,),
        "nao_provavel": (2,),
        "dominio": (1, 2, 8),
        "rotulos": {1: "Zika", 2: "Descartado", 8: "Inconclusivo"},
    },
}
AGRAVO = dbutils.widgets.get("agravo")
CFG_AGRAVO = AGRAVOS[AGRAVO]
PREFIXO_ARQUIVO = CFG_AGRAVO["prefixo"]
CODIGOS_NAO_PROVAVEIS = CFG_AGRAVO["nao_provavel"]

# UF: sigla -> (código IBGE, nome)
UFS = {
    "RO": (11, "Rondônia"), "AC": (12, "Acre"), "AM": (13, "Amazonas"),
    "RR": (14, "Roraima"), "PA": (15, "Pará"), "AP": (16, "Amapá"),
    "TO": (17, "Tocantins"), "MA": (21, "Maranhão"), "PI": (22, "Piauí"),
    "CE": (23, "Ceará"), "RN": (24, "Rio Grande do Norte"), "PB": (25, "Paraíba"),
    "PE": (26, "Pernambuco"), "AL": (27, "Alagoas"), "SE": (28, "Sergipe"),
    "BA": (29, "Bahia"), "MG": (31, "Minas Gerais"), "ES": (32, "Espírito Santo"),
    "RJ": (33, "Rio de Janeiro"), "SP": (35, "São Paulo"), "PR": (41, "Paraná"),
    "SC": (42, "Santa Catarina"), "RS": (43, "Rio Grande do Sul"),
    "MS": (50, "Mato Grosso do Sul"), "MT": (51, "Mato Grosso"),
    "GO": (52, "Goiás"), "DF": (53, "Distrito Federal"),
}
UF_SIGLA = dbutils.widgets.get("uf").strip().upper() or "MG"
if UF_SIGLA not in UFS:
    raise ValueError(f"UF inválida: {UF_SIGLA!r}. Use uma sigla como MG, SP, GO.")
UF_CODIGO_IBGE, UF_NOME = UFS[UF_SIGLA]

ANO_INICIO_FONTE = int(dbutils.widgets.get("ano_inicio_fonte").strip() or 2016)
SUFIXO_SCHEMA = "".join(
    c for c in dbutils.widgets.get("sufixo_schema").strip().lower() if c.isalnum() or c == "_"
)
USAR_CACHE_IBGE = dbutils.widgets.get("usar_cache_ibge") == "sim"
_simular = dbutils.widgets.get("simular_ano_alterado").strip()
SIMULAR_ANO_ALTERADO = int(_simular) if _simular.isdigit() else None
BENCHMARK_GRANULARIDADE = dbutils.widgets.get("benchmark_granularidade") == "sim"
REPETICOES_BENCHMARK = max(1, int(dbutils.widgets.get("repeticoes_benchmark").strip() or 10))
EXPORTAR_CSV = dbutils.widgets.get("exportar_csv") == "sim"
EXPERIMENTO = dbutils.widgets.get("experimento").strip()
CONFIGURACAO = dbutils.widgets.get("configuracao").strip()
_rep = dbutils.widgets.get("repeticao").strip()
REPETICAO = int(_rep) if _rep.lstrip("-").isdigit() else None
AQUECIMENTO = dbutils.widgets.get("aquecimento") == "sim"
SIMULAR_FALHA = dbutils.widgets.get("simular_falha").strip()
_ano_falha = dbutils.widgets.get("simular_falha_ano").strip()
SIMULAR_FALHA_ANO = int(_ano_falha) if _ano_falha.isdigit() else None
if SIMULAR_FALHA and not SUFIXO_SCHEMA:
    raise ValueError("simular_falha só pode ser usado com sufixo_schema (ex.: 'aud').")

# Versão do NOTEBOOK (registrada nas métricas). A versão da lógica da Silver é
# PIPELINE_VERSION, na seção 2: ela não mudou para dengue, então a Silver
# existente continua válida e não é reprocessada.
NOTEBOOK_VERSION = "10"

# COMMAND ----------

# DBTITLE 1,1. IMPORTAÇÕES
# ==============================================================================
# 1. IMPORTAÇÕES
# ==============================================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    IntegerType,
    LongType,
    DoubleType,
    StringType
)

from datetime import datetime, timezone

import requests
import os
import hashlib
import zipfile
import shutil
import time

# Modo ANSI desligado nesta sessão. Com ele ligado (padrão em computação
# serverless), divisão por zero e conversões inválidas LANÇAM ERRO em vez de
# retornar NULL. As tabelas Gold têm dezenas de taxas (letalidade, incidência,
# % de hospitalização...) cujo denominador pode ser 0 em algum ano/sexo/município
# da série ampliada; o comportamento desejado é NULL, não interromper o pipeline.
try:
    spark.conf.set("spark.sql.ansi.enabled", "false")
    print("[CONFIG] spark.sql.ansi.enabled = false (divisão por zero -> NULL)")
except Exception as e:
    print(f"[CONFIG][WARN] Não foi possível desligar o modo ANSI: {e}")

# COMMAND ----------

# DBTITLE 1,2. CONFIGURAÇÕES GLOBAIS
# ==============================================================================
# 2. CONFIGURAÇÕES GLOBAIS
# ==============================================================================

# Série histórica ampliada (era 2022): o canal endêmico precisa de vários anos
# anteriores para estimar o comportamento esperado de cada semana. Com 2016 há
# até 7 anos de histórico para os anos-alvo a partir de 2023.
# Se alguma URL de ano antigo não existir, o pipeline registra "INDISPONIVEL_*"
# e segue com os anos disponíveis (ver seção 9).
START_YEAR = ANO_INICIO_FONTE  # widget ano_inicio_fonte (padrão 2016)
END_YEAR = 2026

SOURCE_YEARS = list(range(START_YEAR, END_YEAR + 1))

SOURCE_URL_TEMPLATE = (
    "https://s3.sa-east-1.amazonaws.com/"
    f"ckan.saude.gov.br/SINAN/{CFG_AGRAVO['pasta']}/csv/"
    f"{CFG_AGRAVO['prefixo']}BR" "{yy}.csv.zip"
)

HEADERS = {
    "User-Agent": "Databricks-Dengue-MG-TCC/7.0"
}

# Versão da lógica da Silver. Sempre que a regra de transformação mudar,
# incremente este valor: o pipeline detecta a diferença e reprocessa todos
# os anos automaticamente (não é preciso apagar tabelas nem usar o widget).
PIPELINE_VERSION = "9"  # v9: decodificação completa (laboratório, sorotipo, autoctonia, gravidade, tempos). v8: sintomas/comorbidades, DT_DISPONIVEL, código 8

# Código IBGE da UF analisada: vem do widget "uf" (MG = 31). Ver UFS acima.

# ------------------------------------------------------------------------------
# Parâmetros das análises do TCC (seções 39.x)
# ------------------------------------------------------------------------------
# Guarda uma cópia de cada versão baixada do SINAN em raw/historico/. Permite
# reconstruir, no futuro, como a base estava em cada data (ocupa espaço).
ARQUIVAR_VERSOES_FONTE = True

# Incidência anual (casos prováveis/100 mil hab.) considerada "alta" pelo MS
LIMIAR_ALTA_INCIDENCIA = 300.0

# Canal endêmico: quantos anos anteriores usar, mínimo para calcular e anos
# epidêmicos a excluir do histórico (ex.: [2019, 2024]). O padrão é não excluir
# nenhum; rode uma segunda vez com os anos epidêmicos excluídos para a análise
# de sensibilidade do artigo.
JANELA_ANOS_CANAL = 7
MIN_ANOS_HISTORICO = 3
ANOS_EXCLUIDOS_CANAL = [
    int(a) for a in dbutils.widgets.get("anos_excluidos_canal").replace(" ", "").split(",")
    if a.strip().isdigit()
]

# Nowcasting (seção 39.5c): semanas com menos casos que isso (estado) são
# ignoradas no resumo de erro, para o erro percentual não ser dominado por ruído.
NOWCAST_MIN_CASOS = 50

# Campos clínicos do SINAN (codificação 1 = sim, 2 = não, demais = ignorado).
# nome_padronizado -> coluna original do arquivo
SINTOMAS = {
    "febre": "FEBRE", "mialgia": "MIALGIA", "cefaleia": "CEFALEIA",
    "exantema": "EXANTEMA", "vomito": "VOMITO", "nausea": "NAUSEA",
    "dor_costas": "DOR_COSTAS", "conjuntivite": "CONJUNTVIT",
    "artrite": "ARTRITE", "artralgia": "ARTRALGIA", "petequias": "PETEQUIA_N",
    "leucopenia": "LEUCOPENIA", "prova_do_laco": "LACO", "dor_retroorbitaria": "DOR_RETRO",
}
COMORBIDADES = {
    "diabetes": "DIABETES", "doenca_hematologica": "HEMATOLOG",
    "hepatopatia": "HEPATOPAT", "doenca_renal": "RENAL",
    "hipertensao": "HIPERTENSA", "doenca_acido_peptica": "ACIDO_PEPT",
    "doenca_autoimune": "AUTO_IMUNE",
}
SINAIS_ALARME = {
    "hipotensao": "ALRM_HIPOT", "plaquetopenia": "ALRM_PLAQ", "vomitos_persistentes": "ALRM_VOM",
    "sangramento": "ALRM_SANG", "hematocrito_aumentado": "ALRM_HEMAT",
    "dor_abdominal": "ALRM_ABDOM", "letargia": "ALRM_LETAR",
    "hepatomegalia": "ALRM_HEPAT", "acumulo_liquidos": "ALRM_LIQ",
}

# Alertas em tempo real (seção 39.5b)
# Defasagem de informação, em semanas: um caso só "existe" para o alerta da
# semana S se foi notificado até o fim da semana S + defasagem. 0 = só o que já
# estava notificado ao fim da própria semana. "final" (sem filtro) é calculado
# sempre, como referência.
DEFASAGENS_INFORMACAO = [0, 1, 2, 4]
# Limiares de incidência anual (casos prováveis/100 mil) usados como "verdade
# de referência" na análise de sensibilidade.
LIMIARES_SENSIBILIDADE = [100.0, 300.0, 500.0]

# Revisão dos dados: idade mínima (em semanas) para considerar uma semana
# "consolidada" e usá-la como valor final de referência
SEMANAS_CONSOLIDACAO = 12

# Canal endêmico: nº de semanas seguidas acima do limite para disparar alerta.
# Rode com 1, 2 e 3 para a análise de sensibilidade do TCC.
SEMANAS_CONSECUTIVAS_ALERTA = int(dbutils.widgets.get("semanas_consecutivas"))

# COMMAND ----------

# DBTITLE 1,3. DESCOBRIR CATÁLOGO DISPONÍVEL
# ==============================================================================
# 3. DESCOBRIR CATÁLOGO DISPONÍVEL
# ==============================================================================

catalog_rows = spark.sql("SHOW CATALOGS").collect()

catalogs = [r[0] for r in catalog_rows]

preferred = [
    c for c in catalogs
    if c.lower() in {"workspace", "main"}
]

if preferred:

    CATALOG = preferred[0]

else:

    available_catalogs = [
        c for c in catalogs
        if c.lower() not in {
            "hive_metastore",
            "system",
            "samples"
        }
    ]

    if not available_catalogs:
        raise Exception(
            "Nenhum catálogo apropriado foi encontrado."
        )

    CATALOG = available_catalogs[0]

# COMMAND ----------

# DBTITLE 1,4. BANCO / VOLUME
# ==============================================================================
# 4. BANCO / VOLUME
# ==============================================================================

# Schema de análise: <agravo>_<uf> (dengue_mg, chikungunya_mg, dengue_sp...).
# Com sufixo_schema (ex.: "exp") vira dengue_mg_exp: experimentos ficam
# separados das tabelas usadas no artigo.
SCHEMA_BASE = f"{AGRAVO}_{UF_SIGLA.lower()}"
SCHEMA = SCHEMA_BASE + (f"_{SUFIXO_SCHEMA}" if SUFIXO_SCHEMA else "")

# Os arquivos do SINAN são NACIONAIS (um por ano, todas as UFs). Por isso o
# download fica num volume por AGRAVO, compartilhado por todas as UFs e
# experimentos: ninguém baixa o mesmo arquivo duas vezes. Para dengue continua
# sendo o volume antigo (dengue_mg/raw), onde os arquivos já estão.
RAW_SCHEMA = "dengue_mg" if AGRAVO == "dengue" else f"{AGRAVO}_raw"

VOLUME = "raw"

# Volume do schema de análise: ibge/, validacao/, exportacoes/
VOLUME_PATH = (
    f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
)

# Volume dos arquivos baixados do SINAN (por agravo)
RAW_VOLUME_PATH = f"/Volumes/{CATALOG}/{RAW_SCHEMA}/{VOLUME}"

# Métricas de tempo de TODAS as execuções (todos os agravos, UFs e
# experimentos) numa tabela só, lida pelo notebook 03_analise_estatistica.
METRICAS_SCHEMA = "arboviroses_metricas"

# Prefixo das tabelas Gold: gold_dengue_*, gold_chikungunya_*, gold_zika_*
GOLD_PREFIX = f"gold_{AGRAVO}"

# COMMAND ----------

# DBTITLE 1,5. TABELAS
# ==============================================================================
# 5. TABELAS
# ==============================================================================

BRONZE_TABLE = (
    f"{CATALOG}.{SCHEMA}.bronze_{SCHEMA_BASE}"
)

SILVER_TABLE = (
    f"{CATALOG}.{SCHEMA}.silver_{SCHEMA_BASE}"
)

MANIFEST_TABLE = (
    f"{CATALOG}.{RAW_SCHEMA}.source_manifest"
)


# -----------------------------
# GOLD
# -----------------------------

GOLD_WEEKLY = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_weekly"
)

GOLD_ANNUAL = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_annual"
)

GOLD_MUNICIPAL = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_municipal"
)

GOLD_DEMOGRAPHIC = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_demographic"
)

GOLD_SEVERITY = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_severity"
)

GOLD_HOSPITALIZATION = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_hospitalization"
)

GOLD_MONTHLY = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_monthly"
)

GOLD_COMPARISON = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_comparison"
)

GOLD_QUALITY = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_data_quality"
)

GOLD_ALERTAS = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_alertas"
)

GOLD_INDICATORS = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_indicators"
)

GOLD_MUNICIPAL_WEEKLY = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_municipal_weekly"
)

# -----------------------------
# GOLD - SEXO
# -----------------------------

GOLD_SEXO_SUMMARY = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_sexo_summary"
)

GOLD_SEXO_ANUAL = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_sexo_anual"
)

GOLD_SEXO_FAIXA = (
    f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_sexo_faixa"
)

# -----------------------------
# GOLD - ANÁLISES DO TCC
# -----------------------------

GOLD_ATRASO = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_atraso_notificacao"
GOLD_ATRASO_SEMANAL = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_atraso_semanal"
GOLD_SNAPSHOT = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_snapshot_semanal"
GOLD_REVISAO = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_revisao_dados"
GOLD_REVISAO_RESUMO = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_revisao_resumo"
GOLD_CANAL_UF = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_canal_endemico"
GOLD_CANAL_MUN = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_canal_endemico_municipal"
GOLD_ALERTAS_MUN_ANO = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_alertas_municipio_ano"
GOLD_AVALIACAO_ALERTAS = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_avaliacao_alertas"
GOLD_COMPLETUDE = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_completude"
GOLD_VALIDACAO = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_validacao_oficial"
GOLD_ALERTAS_RT = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_alertas_tempo_real"
GOLD_SINTOMAS = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_sintomas"
GOLD_PERFIL = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_perfil"
GOLD_LABORATORIO = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_laboratorio"
GOLD_AUTOCTONIA = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_autoctonia"
GOLD_TEMPOS = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_tempos"
GOLD_GRAVIDADE_SINAIS = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_gravidade_sinais"
GOLD_CUBO_SEMANAL = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_cubo_semanal"
GOLD_REGIONAL = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_regional"
GOLD_INCIDENCIA = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_incidencia"
GOLD_DEMOGRAFICO_SEMANAL = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_demografico_semanal"
GOLD_CLINICO_SEMANAL = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_clinico_semanal"
GOLD_HOSPITALIZACAO_SEMANAL = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_hospitalizacao_semanal"
GOLD_FATORES_RISCO = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_fatores_risco"
GOLD_NOWCAST = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_nowcast_estado"
GOLD_NOWCAST_RESUMO = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_nowcast_resumo"
GOLD_FATORES_COMPLETUDE = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_fatores_completude"
GOLD_TESTES_QUALIDADE = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_testes_qualidade"
GOLD_LINHAGEM = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_linhagem"
VOLUME_ANO_TABLE = f"{CATALOG}.{SCHEMA}.pipeline_volume_por_ano"
GOLD_DIST_CLASSIFICACAO = f"{CATALOG}.{SCHEMA}.{GOLD_PREFIX}_distribuicao_classificacao"

# COMMAND ----------

# DBTITLE 1,6. CRIAÇÃO DO SCHEMA E VOLUME
# ==============================================================================
# 6. CRIAÇÃO DO SCHEMA E VOLUME
# ==============================================================================

spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS "
    f"{CATALOG}.{SCHEMA}"
)

spark.sql(
    f"CREATE VOLUME IF NOT EXISTS "
    f"{CATALOG}.{SCHEMA}.{VOLUME}"
)

# Schema/volume dos arquivos baixados (compartilhado pelo agravo)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{RAW_SCHEMA}.{VOLUME}")

# Schema das métricas de tempo (compartilhado por todas as execuções)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{METRICAS_SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{METRICAS_SCHEMA}.arquivos")

# COMMAND ----------

# DBTITLE 1,7. IDENTIFICAÇÃO DA EXECUÇÃO
# ==============================================================================
# 7. IDENTIFICAÇÃO DA EXECUÇÃO
# ==============================================================================

RUN_ID = datetime.now(
    timezone.utc
).strftime(
    "%Y%m%dT%H%M%S%fZ"
)

# perf_counter: relógio monotônico, próprio para medir durações
RUN_START = time.perf_counter()


print("=" * 80)

print(
    f"[INFO] Catálogo : {CATALOG}"
)

print(
    f"[INFO] Schema   : {SCHEMA}"
)

print(
    f"[INFO] Volume   : {VOLUME_PATH}"
)

print(
    f"[INFO] Run ID   : {RUN_ID}"
)
print(f"[INFO] Agravo   : {CFG_AGRAVO['nome']} | UF: {UF_SIGLA} ({UF_NOME}) | "
      f"arquivos {START_YEAR}-{END_YEAR} | fonte em {RAW_VOLUME_PATH}")
if EXPERIMENTO:
    print(f"[INFO] Experimento: {EXPERIMENTO} | configuração: {CONFIGURACAO or '-'} | "
          f"repetição: {REPETICAO} | aquecimento: {AQUECIMENTO}")

print("=" * 80)

# COMMAND ----------

# DBTITLE 1,Tabela de métricas do pipeline (tempo real por camada)
# ==============================================================================
# TABELA DE MÉTRICAS DO PIPELINE (tempo real de execução por camada)
# ==============================================================================
# Uma linha por camada e por execução. Camadas medidas:
#   verificacao_fonte : HEAD no OpenDataSUS + download/extração quando houve
#                       mudança (depende da rede; reportar à parte no artigo)
#   bronze, silver    : leitura do CSV, padronização e gravação Delta
#   ibge              : dimensão de população (API do IBGE ou cache)
#   gold_calculo      : todas as tabelas analíticas, até gravar as Gold e views
#   gold_manutencao   : OPTIMIZE, linhagem e validação final
# As etiquetas experimento/configuracao/repeticao/aquecimento vêm dos widgets e
# permitem calcular média, mediana, IQR e IC no notebook 03_analise_estatistica.
# A tabela antiga dengue_mg.pipeline_metrics (versões <= 9) não é apagada.
# ==============================================================================

METRICS_TABLE = f"{CATALOG}.{METRICAS_SCHEMA}.pipeline_metrics"
BENCH_TABLE = f"{CATALOG}.{METRICAS_SCHEMA}.benchmark_granularidade"

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {METRICS_TABLE}
    (
        run_id STRING,
        camada STRING,
        duracao_segundos DOUBLE,
        registros_processados BIGINT,
        executado_em TIMESTAMP,
        modo_execucao STRING,
        anos_processados STRING,
        n_anos_processados INT,
        forcado BOOLEAN,
        agravo STRING,
        uf STRING,
        schema_analise STRING,
        ano_inicio_fonte INT,
        n_anos_fonte INT,
        experimento STRING,
        configuracao STRING,
        repeticao INT,
        aquecimento BOOLEAN,
        observacao STRING,
        notebook_version STRING,
        ambiente STRING
    )
    USING DELTA
    """
)


def _descrever_ambiente():
    """Versão do runtime e tipo de máquina, gravados junto com cada métrica
    (em serverless o hardware não é fixo; isso precisa constar no artigo)."""
    partes = [f"spark={spark.version}"]
    for rotulo, chave in [
        ("dbr", "spark.databricks.clusterUsageTags.sparkVersion"),
        ("node", "spark.databricks.clusterUsageTags.nodeTypeId"),
        ("workers", "spark.databricks.clusterUsageTags.clusterWorkers"),
    ]:
        try:
            partes.append(f"{rotulo}={spark.conf.get(chave)}")
        except Exception:
            pass
    if len(partes) == 1:
        partes.append("serverless/sem tags de cluster")
    return "; ".join(partes)


AMBIENTE = _descrever_ambiente()


def registrar_metrica(run_id, camada, duracao_segundos, registros_processados=None,
                      modo=None, observacao=None):
    """Grava a duração real (medida com time.perf_counter()) de uma camada do
    pipeline, com o modo de execução (incremental x completo x somente_gold), os
    anos processados e as etiquetas do experimento."""
    anos_proc = sorted(int(y) for y in globals().get("changed_years", []) or [])
    anos_disp = sorted(int(y) for y, _ in globals().get("downloaded_paths", []) or [])
    if modo is None:
        modo = "completo" if anos_proc and anos_proc == anos_disp else "incremental"
        if globals().get("SOMENTE_GOLD"):
            modo = "somente_gold"  # não entra na comparação incremental x completo
    row = [(
        run_id,
        camada,
        float(duracao_segundos),
        int(registros_processados) if registros_processados is not None else None,
        datetime.now(timezone.utc),
        modo,
        ",".join(str(a) for a in anos_proc),
        len(anos_proc),
        bool(FORCAR_REPROCESSAMENTO),
        AGRAVO,
        UF_SIGLA,
        SCHEMA,
        int(START_YEAR),
        len(SOURCE_YEARS),
        EXPERIMENTO or None,
        CONFIGURACAO or None,
        REPETICAO,
        bool(AQUECIMENTO),
        observacao,
        NOTEBOOK_VERSION,
        AMBIENTE,
    )]
    df = spark.createDataFrame(
        row,
        schema=(
            "run_id string, camada string, duracao_segundos double, "
            "registros_processados bigint, executado_em timestamp, "
            "modo_execucao string, anos_processados string, n_anos_processados int, "
            "forcado boolean, agravo string, uf string, schema_analise string, "
            "ano_inicio_fonte int, n_anos_fonte int, experimento string, "
            "configuracao string, repeticao int, aquecimento boolean, "
            "observacao string, notebook_version string, ambiente string"
        )
    )
    (
        df.write.format("delta").mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(METRICS_TABLE)
    )
    print(f"[MÉTRICA] {camada} ({modo}): {duracao_segundos:.2f}s"
          + (f" | {registros_processados:,} registros" if registros_processados is not None else ""))

# COMMAND ----------

# DBTITLE 1,8. MANIFESTO DAS FONTES
# ==============================================================================
# 8. MANIFESTO DAS FONTES
# ==============================================================================

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {MANIFEST_TABLE}
    (
        execution_id STRING,
        year INT,
        url STRING,
        etag STRING,
        last_modified STRING,
        content_length BIGINT,
        sha256 STRING,
        downloaded_at TIMESTAMP
    )
    USING DELTA
    """
)

# COMMAND ----------

# DBTITLE 1,9. VERIFICAÇÃO AUTOMÁTICA DA FONTE E DOWNLOAD
# ==============================================================================
# 9. VERIFICAÇÃO AUTOMÁTICA DA FONTE E DOWNLOAD
# ==============================================================================
# A cada execução o pipeline consulta a fonte oficial.
# Se ETag/Last-Modified/Content-Length não mudaram, mantém o cache local.
# Se houver alteração, baixa o novo ZIP, valida, extrai e somente então
# substitui o arquivo anterior. O SHA-256 funciona como validação adicional.
# ==============================================================================

def normalize_etag(value):
    if value is None:
        return None
    return str(value).strip().strip('\"')


def sha256_file(file_path, chunk_size=8 * 1024 * 1024):
    digest = hashlib.sha256()
    with open(file_path, 'rb') as file:
        while True:
            chunk = file.read(chunk_size)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def get_source_metadata(url):
    """Consulta metadados da fonte oficial sem baixar o arquivo."""
    try:
        response = requests.head(
            url,
            headers=HEADERS,
            allow_redirects=True,
            timeout=60
        )

        if not (200 <= response.status_code < 300):
            print(f"[WARN] HEAD {response.status_code} para {url}")
            return None

        headers = response.headers
        content_length = headers.get('Content-Length')
        try:
            content_length = int(content_length) if content_length else None
        except Exception:
            content_length = None

        return {
            'etag': normalize_etag(headers.get('ETag')),
            'last_modified': headers.get('Last-Modified'),
            'content_length': content_length
        }

    except Exception as e:
        print(f"[WARN] Não foi possível consultar metadados: {e}")
        return None


def get_latest_manifest_by_year():
    """Retorna o último manifesto conhecido de cada ano."""
    if not spark.catalog.tableExists(MANIFEST_TABLE):
        return {}

    manifest = spark.table(MANIFEST_TABLE)

    window_manifest = Window.partitionBy('year').orderBy(
        F.desc('downloaded_at')
    )

    rows = (
        manifest
        .withColumn('_rn', F.row_number().over(window_manifest))
        .filter(F.col('_rn') == 1)
        .drop('_rn')
        .collect()
    )

    return {int(row['year']): row.asDict() for row in rows}


def extract_csv_from_zip(zip_file_path, destination_csv, year):
    """Valida o ZIP e extrai o primeiro CSV para um arquivo temporário."""
    if not zipfile.is_zipfile(zip_file_path):
        raise Exception(f"Arquivo baixado não é um ZIP válido: {zip_file_path}")

    temp_csv = f"{destination_csv}.{RUN_ID}.part"

    try:
        with zipfile.ZipFile(zip_file_path, 'r') as archive:
            bad_member = archive.testzip()
            if bad_member:
                raise Exception(
                    f"ZIP corrompido; membro inválido: {bad_member}"
                )

            csv_members = [
                member for member in archive.namelist()
                if member.lower().endswith('.csv')
                and not member.endswith('/')
            ]

            if not csv_members:
                raise Exception(
                    f"Nenhum CSV encontrado no ZIP de {year}."
                )

            # Preferir o CSV esperado; caso não exista, usar o primeiro CSV.
            expected_name = f"{PREFIXO_ARQUIVO}BR{str(year)[-2:]}.csv".lower()
            member = next(
                (m for m in csv_members if os.path.basename(m).lower() == expected_name),
                csv_members[0]
            )

            print(f"[EXTRACT] {year}: {member}")

            with archive.open(member) as source, open(temp_csv, 'wb') as destination:
                shutil.copyfileobj(source, destination, length=8 * 1024 * 1024)

        if not os.path.exists(temp_csv) or os.path.getsize(temp_csv) == 0:
            raise Exception(f"CSV extraído está vazio ou não foi criado: {temp_csv}")

        return temp_csv

    except Exception:
        if os.path.exists(temp_csv):
            os.remove(temp_csv)
        raise


class _RespostaFalsa:
    """Resposta HTTP simulada para os testes de auditabilidade (simular_falha)."""

    def __init__(self, conteudo, interromper=False):
        self.conteudo = conteudo
        self.interromper = interromper
        self.headers = {}

    def raise_for_status(self):
        return None

    def iter_content(self, chunk_size=None):
        if self.interromper:
            yield self.conteudo[: max(1, len(self.conteudo) // 3)]
            raise requests.exceptions.ConnectionError("conexão interrompida (simulada)")
        yield self.conteudo


def _conteudo_com_falha(tipo, year, zip_path):
    import io
    if tipo in ("zip_truncado", "download_interrompido") and os.path.exists(zip_path):
        with open(zip_path, "rb") as f:
            original = f.read(64 * 1024 * 1024)
        return original[: len(original) // 2] if tipo == "zip_truncado" else original
    if tipo == "csv_vazio":
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr(f"{PREFIXO_ARQUIVO}BR{str(year)[-2:]}.csv", "")
        return buf.getvalue()
    return b"isto nao e um arquivo zip " * 4096  # zip_invalido (ou sem arquivo local)


def download_and_replace_source(year, url, year_dir, target_csv, zip_path, metadata):
    """Baixa para arquivo temporário e só substitui a fonte atual após validação."""
    temp_zip = f"{zip_path}.{RUN_ID}.part"

    if os.path.exists(temp_zip):
        os.remove(temp_zip)

    print(f"[DOWNLOAD] Baixando nova versão de {year}...")

    if SIMULAR_FALHA and SIMULAR_FALHA != "rede" and int(year) == SIMULAR_FALHA_ANO:
        print(f"[TESTE] Falha simulada no download de {year}: {SIMULAR_FALHA}")
        response = _RespostaFalsa(
            _conteudo_com_falha(SIMULAR_FALHA, year, zip_path),
            interromper=(SIMULAR_FALHA == "download_interrompido"),
        )
    else:
        response = requests.get(
            url,
            headers=HEADERS,
            stream=True,
            timeout=300
        )
    response.raise_for_status()

    response_etag = normalize_etag(response.headers.get('ETag'))
    response_last_modified = response.headers.get('Last-Modified')
    response_content_length = response.headers.get('Content-Length')

    try:
        response_content_length = (
            int(response_content_length)
            if response_content_length
            else metadata.get('content_length')
        )
    except Exception:
        response_content_length = metadata.get('content_length')

    try:
        with open(temp_zip, 'wb') as file:
            for chunk in response.iter_content(chunk_size=8 * 1024 * 1024):
                if chunk:
                    file.write(chunk)

        if not os.path.exists(temp_zip) or os.path.getsize(temp_zip) == 0:
            raise Exception(f"Download vazio para {year}.")

        new_sha256 = sha256_file(temp_zip)

        if not zipfile.is_zipfile(temp_zip):
            raise Exception(f"ZIP inválido após download de {year}.")

        temp_csv = extract_csv_from_zip(
            temp_zip,
            target_csv,
            year
        )

        # Se o conteúdo é exatamente igual ao manifesto, não reprocessa.
        manifest_sha = metadata.get('sha256') if metadata else None
        if (
            manifest_sha
            and manifest_sha.lower() == new_sha256.lower()
            and os.path.exists(target_csv)
        ):
            os.remove(temp_csv)
            if os.path.exists(temp_zip):
                os.remove(temp_zip)
            print(f"[CACHE] {year}: SHA-256 igual ao último download.")
            return False, new_sha256, {
                'etag': response_etag or metadata.get('etag'),
                'last_modified': response_last_modified or metadata.get('last_modified'),
                'content_length': response_content_length
            }

        # Substituição atômica: o arquivo antigo permanece se algo falhar.
        os.replace(temp_csv, target_csv)
        os.replace(temp_zip, zip_path)

        if ARQUIVAR_VERSOES_FONTE:
            hist_dir = os.path.join(RAW_VOLUME_PATH, "historico", str(year))
            os.makedirs(hist_dir, exist_ok=True)
            shutil.copy2(
                zip_path,
                os.path.join(hist_dir, f"{PREFIXO_ARQUIVO}BR{str(year)[-2:]}_{RUN_ID}_{new_sha256[:12]}.csv.zip")
            )

        final_metadata = {
            'etag': response_etag or metadata.get('etag'),
            'last_modified': response_last_modified or metadata.get('last_modified'),
            'content_length': response_content_length
        }

        print(
            f"[UPDATE] Fonte {year} atualizada. "
            f"SHA-256: {new_sha256[:16]}..."
        )

        return True, new_sha256, final_metadata

    except Exception:
        if os.path.exists(temp_zip):
            os.remove(temp_zip)
        raise


# Cronômetro da checagem da fonte (HEAD + download quando houve mudança)
t_start_verificacao = time.perf_counter()

latest_manifest = get_latest_manifest_by_year()
downloaded_paths = []
changed_years = []
sources_updated = False
source_status = []

for year in SOURCE_YEARS:
    yy = str(year)[-2:]
    year_dir = os.path.join(RAW_VOLUME_PATH, str(year))
    os.makedirs(year_dir, exist_ok=True)

    target_csv = os.path.join(year_dir, f"{PREFIXO_ARQUIVO}BR{yy}.csv")
    zip_path = os.path.join(year_dir, f"{PREFIXO_ARQUIVO}BR{yy}.csv.zip")
    url = SOURCE_URL_TEMPLATE.format(yy=yy)

    previous = latest_manifest.get(year, {})
    local_exists = os.path.exists(target_csv)
    zip_exists = os.path.exists(zip_path)

    # Modo somente_gold: não consulta a internet; só registra os anos que já
    # estão no volume (a Gold usa essa lista e o manifesto para o snapshot).
    if SOMENTE_GOLD:
        if local_exists:
            downloaded_paths.append((year, target_csv))
            source_status.append((year, 'SOMENTE_GOLD_USOU_CACHE'))
        else:
            source_status.append((year, 'SOMENTE_GOLD_SEM_ARQUIVO_LOCAL'))
        continue

    print(f"\n[CHECK] Verificando fonte oficial de {year}...")

    if SIMULAR_FALHA == "rede" and year == SIMULAR_FALHA_ANO:
        print(f"[TESTE] Falha de rede simulada na consulta de {year}.")
        metadata = None
    else:
        metadata = get_source_metadata(url)

    # --------------------------------------------------------------------------
    # Fonte indisponível
    # --------------------------------------------------------------------------
    if metadata is None:
        if local_exists:
            print(
                f"[WARN] Fonte {year} indisponível agora. "
                f"Mantendo arquivo local existente."
            )
            downloaded_paths.append((year, target_csv))
            source_status.append((year, 'INDISPONIVEL_MANTEVE_CACHE'))
        else:
            print(
                f"[SKIP] Fonte {year} indisponível e não existe cache local."
            )
            source_status.append((year, 'INDISPONIVEL_SEM_CACHE'))
        continue

    # --------------------------------------------------------------------------
    # Arquivo não existe localmente -> download obrigatório
    # --------------------------------------------------------------------------
    needs_download = not local_exists

    # --------------------------------------------------------------------------
    # Arquivo existe: compara metadados com o último manifesto
    # --------------------------------------------------------------------------
    if local_exists and previous:
        previous_etag = normalize_etag(previous.get('etag'))
        previous_last_modified = previous.get('last_modified')
        previous_length = previous.get('content_length')

        comparable_fields = []

        if metadata.get('etag') and previous_etag:
            comparable_fields.append(
                metadata.get('etag') == previous_etag
            )

        if metadata.get('last_modified') and previous_last_modified:
            comparable_fields.append(
                metadata.get('last_modified') == previous_last_modified
            )

        if metadata.get('content_length') is not None and previous_length is not None:
            comparable_fields.append(
                int(metadata.get('content_length')) == int(previous_length)
            )

        if comparable_fields:
            # Se qualquer metadado relevante mudou, considera atualização.
            metadata_changed = not all(comparable_fields)
            needs_download = metadata_changed

            if not metadata_changed:
                print(
                    f"[CACHE] {year}: ETag/Last-Modified/tamanho "
                    f"compatíveis com o manifesto."
                )
        else:
            # Sem metadados comparáveis, usa SHA-256 local quando possível.
            if zip_exists and previous.get('sha256'):
                local_sha = sha256_file(zip_path)
                if local_sha.lower() == str(previous['sha256']).lower():
                    print(f"[CACHE] {year}: SHA-256 local confere com manifesto.")
                    needs_download = False
                else:
                    print(f"[UPDATE] {year}: SHA-256 local diferente do manifesto.")
                    needs_download = True
            else:
                print(f"[CHECK] {year}: metadados insuficientes; será baixado para conferência.")
                needs_download = True

    elif local_exists and not previous:
        # Arquivo local antigo sem manifesto: baixa uma vez para estabelecer a
        # referência confiável no manifesto.
        print(
            f"[CHECK] {year}: existe cache, mas não há manifesto. "
            f"Baixando para criar referência."
        )
        needs_download = True

    if SIMULAR_FALHA and SIMULAR_FALHA != "rede" and year == SIMULAR_FALHA_ANO:
        needs_download = True  # força o download (com falha) deste ano

    # --------------------------------------------------------------------------
    # Download somente quando necessário
    # --------------------------------------------------------------------------
    if needs_download:
        try:
            changed, new_sha256, final_metadata = download_and_replace_source(
                year,
                url,
                year_dir,
                target_csv,
                zip_path,
                previous if previous else {}
            )

            if changed:
                changed_years.append(year)
                sources_updated = True

            # Grava o manifesto mesmo quando o SHA-256 não mudou (evita
            # re-download eterno quando só o ETag/Last-Modified muda).
            manifest_row = [
                (
                    RUN_ID,
                    int(year),
                    url,
                    final_metadata.get('etag'),
                    final_metadata.get('last_modified'),
                    final_metadata.get('content_length'),
                    new_sha256,
                    datetime.now(timezone.utc)
                )
            ]

            manifest_df = spark.createDataFrame(
                manifest_row,
                schema=(
                    'execution_id string, year int, url string, '
                    'etag string, last_modified string, '
                    'content_length long, sha256 string, downloaded_at timestamp'
                )
            )

            (
                manifest_df.write
                .format('delta')
                .mode('append')
                .saveAsTable(MANIFEST_TABLE)
            )

            source_status.append(
                (year, 'ATUALIZADO' if changed else 'SEM_ALTERACAO_SHA256')
            )

        except Exception as e:
            # Nunca destrói o arquivo antigo se o novo download falhar.
            if local_exists:
                print(
                    f"[WARN] Falha ao atualizar {year}: {e}. "
                    f"Mantendo arquivo local anterior."
                )
                source_status.append((year, 'ERRO_MANTEVE_CACHE'))
            else:
                print(
                    f"[WARN] Falha ao baixar {year}: {e}. "
                    f"Ano será ignorado nesta execução."
                )
                source_status.append((year, 'ERRO_SEM_CACHE'))
                continue

    # --------------------------------------------------------------------------
    # Garantir que o CSV local esteja disponível para o processamento
    # --------------------------------------------------------------------------
    if os.path.exists(target_csv):
        downloaded_paths.append((year, target_csv))
        print(f"[OK] Fonte {year} disponível para o ETL.")


# ------------------------------------------------------------------------------
# Fonte já processada POR ESTE SCHEMA. O download é compartilhado por todas as
# UFs do agravo; se outra UF (ou um experimento) baixou a versão nova, o
# manifesto já está atualizado e o ETag "não mudou" para esta execução. Por isso
# cada schema guarda o SHA-256 da versão que entrou na sua Silver e reprocessa os
# anos em que o SHA atual for diferente.
# ------------------------------------------------------------------------------
PROCESSADO_TABLE = f"{CATALOG}.{SCHEMA}.fonte_processada"


def sha_atual_por_ano():
    manif = get_latest_manifest_by_year()
    return {int(y): (manif.get(int(y)) or {}).get("sha256") for y, _ in downloaded_paths}


if not SOMENTE_GOLD and spark.catalog.tableExists(PROCESSADO_TABLE):
    _proc = {int(r["year"]): r["sha256"] for r in spark.table(PROCESSADO_TABLE).collect()}
    for _ano, _sha in sha_atual_por_ano().items():
        if _sha and _proc.get(_ano) != _sha and _ano not in changed_years:
            print(f"[CHECK] {_ano}: versão da fonte diferente da que este schema processou.")
            changed_years.append(_ano)
            sources_updated = True

if not downloaded_paths:
    raise Exception(
        'Nenhuma fonte do SINAN/OpenDataSUS está disponível para processamento.'
    )

print("\n" + "=" * 90)
print("VERIFICAÇÃO DAS FONTES CONCLUÍDA")
print("=" * 90)
print(f"Anos disponíveis : {[year for year, _ in downloaded_paths]}")
print(f"Anos atualizados  : {changed_years if changed_years else 'Nenhum'}")
print(f"Houve atualização : {'SIM' if sources_updated else 'NÃO'}")
print("Status por ano:")
for year, status in source_status:
    print(f"  {year}: {status}")
print("=" * 90)

# Se nenhuma fonte mudou, normalmente não há necessidade de reprocessar Bronze/Silver/Gold.
# EXCEÇÃO: se o pipeline estiver sendo executado pela primeira vez, ou se alguma
# tabela principal tiver sido apagada, precisamos reconstruir as camadas.
required_tables = [
    BRONZE_TABLE,
    SILVER_TABLE,
    GOLD_WEEKLY,
    GOLD_INDICATORS
]
missing_required_tables = [
    table_name
    for table_name in required_tables
    if not spark.catalog.tableExists(table_name)
]

if SOMENTE_GOLD:
    # Só recalcula a Gold: exige Bronze/Silver prontas e nunca as regrava.
    if not spark.catalog.tableExists(SILVER_TABLE):
        raise Exception(
            f"Modo 'somente_gold' exige a Silver pronta ({SILVER_TABLE}). "
            "Rode uma vez em modo 'completo' antes."
        )
    sources_updated = True
    changed_years = []
    print(
        "[SOMENTE_GOLD] Bronze/Silver preservadas; a Gold será recalculada "
        f"(semanas consecutivas = {SEMANAS_CONSECUTIVAS_ALERTA}, "
        f"anos excluídos do canal = {ANOS_EXCLUIDOS_CANAL or 'nenhum'})."
    )

elif missing_required_tables:
    print(
        "[INIT] Tabelas ausentes detectadas: "
        f"{missing_required_tables}. Reconstrução necessária."
    )
    sources_updated = True
    if not changed_years:
        # Na primeira execução, todos os arquivos locais disponíveis precisam
        # ser carregados na Bronze/Silver.
        changed_years = [year for year, _ in downloaded_paths]

def versao_da_tabela(table_name):
    try:
        props = spark.sql(f"DESCRIBE DETAIL {table_name}").collect()[0]["properties"]
        return (props or {}).get("pipeline.versao")
    except Exception:
        return None


if spark.catalog.tableExists(SILVER_TABLE) and not SOMENTE_GOLD:
    versao_silver = versao_da_tabela(SILVER_TABLE)
    if versao_silver != PIPELINE_VERSION:
        print(
            f"[VERSÃO] Silver gerada pela versão {versao_silver!r}; código atual é "
            f"{PIPELINE_VERSION!r}. Reprocessando todos os anos com as regras novas."
        )
        sources_updated = True
        changed_years = [year for year, _ in downloaded_paths]

if FORCAR_REPROCESSAMENTO and not SOMENTE_GOLD:
    print(
        "[FORÇAR] Widget 'forcar_reprocessamento' = 'sim'. "
        "Reprocessando todos os anos disponíveis, independente de mudança na fonte."
    )
    sources_updated = True
    changed_years = [year for year, _ in downloaded_paths]

# ------------------------------------------------------------------------------
# Simulação de atualização incremental (experimento de custo): age como se só
# SIMULAR_ANO_ALTERADO tivesse mudado na fonte. Representa a atualização semanal
# do arquivo do ano corrente, detectada pelo ETag/SHA-256.
# ------------------------------------------------------------------------------
_anos_disponiveis_local = [year for year, _ in downloaded_paths]
if (
    SIMULAR_ANO_ALTERADO is not None
    and not SOMENTE_GOLD
    and not FORCAR_REPROCESSAMENTO
    and not missing_required_tables
):
    if SIMULAR_ANO_ALTERADO in _anos_disponiveis_local:
        print(f"[SIMULAÇÃO] Tratando {SIMULAR_ANO_ALTERADO} como o único ano alterado na fonte.")
        sources_updated = True
        changed_years = [SIMULAR_ANO_ALTERADO]
    else:
        print(f"[SIMULAÇÃO][WARN] {SIMULAR_ANO_ALTERADO} não está entre os anos disponíveis.")

# Métrica da verificação da fonte (inclui o download, se houve). Registrada
# ANTES da saída antecipada: é o custo diário de "checar e não fazer nada".
_baixados = [y for y, s in source_status if s == 'ATUALIZADO']
registrar_metrica(
    RUN_ID, "verificacao_fonte", time.perf_counter() - t_start_verificacao,
    modo=None if sources_updated else "sem_atualizacao",
    observacao=f"anos verificados={len(SOURCE_YEARS)}; baixados={_baixados or 'nenhum'}",
)

# Se nenhuma fonte mudou, não há necessidade de reprocessar Bronze/Silver/Gold.
# Isso evita custo desnecessário quando o Job é executado diariamente ou de hora
# em hora. O notebook encerra com sucesso e o dashboard continua usando a
# última versão válida das tabelas Delta.
if not sources_updated:
    print(
        "[NO UPDATE] Nenhuma alteração detectada na fonte oficial. "
        "Bronze, Silver e Gold permanecem na última versão processada."
    )
    print(f"[INFO] Execução encerrada: {RUN_ID}")
    try:
        display(
            spark.table(MANIFEST_TABLE)
            .orderBy(F.desc('downloaded_at'))
            .limit(20)
        )
    except Exception:
        pass
    import json as _json_exit
    dbutils.notebook.exit(_json_exit.dumps({
        "status": "NO_UPDATE", "run_id": RUN_ID, "schema": SCHEMA,
        "fontes": {str(a): st for a, st in source_status},
    }))

print(
    f"[UPDATE] Alterações detectadas nos anos: {changed_years}. "
    "Bronze/Silver serão atualizadas somente nesses anos; "
    "a Gold será recalculada integralmente a partir de toda a Silver."
)

# COMMAND ----------

# DBTITLE 1,Iniciar cronômetro da camada Bronze
t_start_bronze = time.perf_counter()

# COMMAND ----------

# DBTITLE 1,10. CAMADA BRONZE
# 10. CAMADA BRONZE
# ==============================================================================
# IMPORTANTE: somente os anos que mudaram são regravados na Bronze.
# O modo de overwrite dinâmico preserva as partições dos demais anos.
# ==============================================================================

# A escrita incremental abaixo usa Delta replaceWhere, que restringe
# explicitamente o overwrite às partições dos anos alterados.

print("\n[BRONZE] Iniciando processamento incremental...")
print(f"[BRONZE] Anos a processar: {changed_years}")


bronze_dfs = []


# Somente os anos alterados entram na escrita incremental da Bronze.
bronze_processing_paths = [
    (year, csv_path)
    for year, csv_path in downloaded_paths
    if year in changed_years
]

for year, csv_path in bronze_processing_paths:

    print(
        f"[BRONZE] Lendo arquivo atualizado {year}..."
    )


    df_raw = (
        spark.read

        .option(
            "header",
            "true"
        )

        .option(
            "sep",
            ","
        )

        .option(
            "inferSchema",
            "false"
        )

        .option(
            "encoding",
            "ISO-8859-1"
        )

        .option(
            "mode",
            "DROPMALFORMED"
        )

        .csv(csv_path)
    )


    # --------------------------------------------------------------------------
    # Padronização dos nomes
    # --------------------------------------------------------------------------

    for column_name in df_raw.columns:

        normalized = (
            column_name
            .strip()
            .upper()
        )

        if column_name != normalized:

            df_raw = df_raw.withColumnRenamed(
                column_name,
                normalized
            )


    # --------------------------------------------------------------------------
    # Metadados de ingestão
    # --------------------------------------------------------------------------

    df_meta = (
        df_raw

        .withColumn(
            "_source_year",
            F.lit(year)
        )

        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )

        .withColumn(
            "_run_id",
            F.lit(RUN_ID)
        )
    )


    bronze_dfs.append(
        df_meta
    )

# COMMAND ----------

# DBTITLE 1,11. UNIÃO DOS ANOS
# ==============================================================================
# 11. UNIÃO DOS ANOS
# ==============================================================================

from functools import reduce


if not bronze_dfs and not SOMENTE_GOLD:

    raise Exception(
        "Nenhum arquivo alterado foi carregado para a Bronze. "
        "Verifique changed_years e os arquivos locais."
    )


if bronze_dfs:
    df_bronze_union = reduce(
        lambda df1, df2:
            df1.unionByName(
                df2,
                allowMissingColumns=True
            ),
        bronze_dfs
    )

# COMMAND ----------

# DBTITLE 1,12. SALVAR BRONZE
# ==============================================================================
# 12. SALVAR BRONZE
# ==============================================================================

print(
    "[BRONZE] Gravando somente as partições dos anos alterados..."
)

# ------------------------------------------------------------------------------
# Escrita segura e realmente incremental:
# replaceWhere substitui somente as partições dos anos alterados.
# As partições dos demais anos permanecem intactas.
# ------------------------------------------------------------------------------
bronze_replace_where = "_source_year IN ({})".format(
    ",".join(str(int(y)) for y in changed_years) or "NULL"
)

if not bronze_dfs:
    print("[BRONZE] Modo somente_gold: nada a gravar.")

elif spark.catalog.tableExists(BRONZE_TABLE) and not FORCAR_REPROCESSAMENTO:
    (
        df_bronze_union
        .write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", bronze_replace_where)
        # Novos arquivos do SINAN às vezes trazem colunas extras; sem
        # mergeSchema a escrita falha com erro de schema.
        .option("mergeSchema", "true")
        .saveAsTable(BRONZE_TABLE)
    )
else:
    # Primeira carga OU reprocessamento forçado: reescreve a Bronze inteira só com
    # os anos disponíveis agora (no experimento de escalabilidade o número de
    # anos muda entre rodadas e não pode sobrar ano de rodada anterior).
    (
        df_bronze_union
        .write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("_source_year")
        .saveAsTable(BRONZE_TABLE)
    )


print(
    "[BRONZE] Concluída."
)

# COMMAND ----------

# DBTITLE 1,13. CARREGAR BRONZE
# ==============================================================================
# 13. CARREGAR BRONZE
# ==============================================================================

df_bronze = (
    spark.table(BRONZE_TABLE)
    .filter(F.col("_source_year").isin([int(y) for y in changed_years]))
)

cols = df_bronze.columns

# COMMAND ----------

# DBTITLE 1,Registrar métrica real da camada Bronze
t_bronze_duration = time.perf_counter() - t_start_bronze
registros_bronze = df_bronze.count()

registrar_metrica(RUN_ID, "bronze", t_bronze_duration, registros_bronze)

# COMMAND ----------

# DBTITLE 1,Iniciar cronômetro da camada Silver
t_start_silver = time.perf_counter()

# COMMAND ----------

# DBTITLE 1,14. IDENTIFICAR COLUNAS
# ==============================================================================
# 14. IDENTIFICAR COLUNAS
# ==============================================================================

def first_existing_column(
    dataframe_columns,
    candidates
):

    for candidate in candidates:

        if candidate in dataframe_columns:

            return candidate

    return None


uf_col = first_existing_column(
    cols,
    [
        "SG_UF_NOT",
        "SG_UF"
    ]
)


mun_col = first_existing_column(
    cols,
    [
        "ID_MN_RESI",
        "ID_MUNICIP"
    ]
)


date_col = first_existing_column(
    cols,
    [
        "DT_NOTIFIC",
        "DT_SIN_PRI"
    ]
)


print(
    f"[INFO] Coluna UF       : {uf_col}"
)

print(
    f"[INFO] Coluna município: {mun_col}"
)

print(
    f"[INFO] Coluna data     : {date_col}"
)

# COMMAND ----------

# DBTITLE 1,15. FILTRO PARA MINAS GERAIS
# ==============================================================================
# 15. FILTRO PARA MINAS GERAIS (POR LOCAL DE RESIDÊNCIA)
# ==============================================================================
# Para calcular incidência com a população do IBGE, numerador e denominador
# precisam se referir ao mesmo território: a população RESIDENTE em MG.
# Por isso o filtro usa o município de residência (ID_MN_RESI) e, quando ele
# estiver vazio, a UF de residência (SG_UF). A versão anterior incluía também
# casos NOTIFICADOS em MG de pessoas que moram em outros estados (SG_UF_NOT),
# o que inflava a incidência.
# ==============================================================================

uf_codigo_str = str(UF_CODIGO_IBGE)

res_mun_col = first_existing_column(cols, ["ID_MN_RESI"])
res_uf_col = first_existing_column(cols, ["SG_UF"])

condition = F.lit(False)

mun_digits = None
if res_mun_col:
    mun_digits = F.regexp_replace(
        F.trim(F.col(res_mun_col).cast("string")), "[^0-9]", ""
    )
    condition = condition | mun_digits.startswith(uf_codigo_str)

if res_uf_col:
    uf_residencia = F.upper(F.trim(F.col(res_uf_col).cast("string")))
    uf_match = uf_residencia.isin(uf_codigo_str, UF_SIGLA)
    if mun_digits is not None:
        # Só usa a UF quando o município de residência não foi informado
        condition = condition | (
            (F.col(res_mun_col).isNull() | (mun_digits == "")) & uf_match
        )
    else:
        condition = condition | uf_match

if not res_mun_col and not res_uf_col:
    raise Exception(
        "Nenhuma coluna de residência (ID_MN_RESI / SG_UF) encontrada na Bronze."
    )

df_mg_bronze = df_bronze.filter(condition)

print(
    f"[SILVER] Filtro de {UF_NOME} por residência aplicado "
    f"(município: {res_mun_col}, UF: {res_uf_col})."
)

# --- Remoção de registros duplicados --------------------------------------------
# Duplicata = linha idêntica em TODAS as colunas originais do SINAN (a coluna
# _source_year entra na chave, então o mesmo registro em arquivos de anos
# diferentes não é fundido). Só os metadados de ingestão são ignorados. A regra
# é conservadora: não tenta adivinhar duplicatas "quase iguais".
colunas_chave_dedup = [
    c for c in df_mg_bronze.columns
    if c not in ("_ingestion_timestamp", "_run_id")
]

n_antes_dedup = df_mg_bronze.count()
df_mg_bronze = df_mg_bronze.dropDuplicates(colunas_chave_dedup)
n_depois_dedup = df_mg_bronze.count()
n_duplicados_removidos = n_antes_dedup - n_depois_dedup

print(
    f"[SILVER] Duplicados exatos removidos: {n_duplicados_removidos:,} "
    f"({(n_duplicados_removidos / n_antes_dedup * 100 if n_antes_dedup else 0):.3f}% "
    f"de {n_antes_dedup:,} registros de MG)."
)

# COMMAND ----------

# DBTITLE 1,16. FUNÇÕES AUXILIARES PARA PADRONIZAÇÃO
# ==============================================================================
# 16. FUNÇÕES AUXILIARES PARA PADRONIZAÇÃO
# ==============================================================================

from functools import reduce

def safe_int(column_name):
    """Converte coluna de texto em INT sem falhar no modo ANSI.
    Os CSVs de anos antigos trazem inteiros como '4064.0'; o cast direto para
    INT quebra com CAST_INVALID_INPUT. Aqui: texto -> DOUBLE -> INT, e valor
    malformado vira NULL em vez de derrubar o pipeline."""
    return F.expr(f"try_cast(try_cast(trim(`{column_name}`) AS DOUBLE) AS INT)")


def parse_date_flexible(dataframe, column_name):
    if column_name is None or column_name not in dataframe.columns:
        return F.lit(None).cast("date")

    # try_to_timestamp devolve NULL quando o texto não bate com o formato
    # (to_date lança erro no modo ANSI). O primeiro formato que funcionar vence.
    raw = f"trim(cast(`{column_name}` as string))"
    return F.coalesce(
        *[
            F.expr(f"cast(try_to_timestamp({raw}, '{fmt}') as date)")
            for fmt in ("yyyy-MM-dd", "yyyyMMdd", "dd/MM/yyyy", "yyyy/MM/dd")
        ]
    )


def first_existing_column(dataframe_columns, candidates):
    for candidate in candidates:
        if candidate in dataframe_columns:
            return candidate
    return None

# COMMAND ----------

# DBTITLE 1,18. IDENTIFICAÇÃO DAS COLUNAS DA SILVER
# ==============================================================================
# 18. IDENTIFICAÇÃO DAS COLUNAS DA SILVER
# ==============================================================================

cols = df_mg_bronze.columns

date_col = first_existing_column(
    cols,
    ["DT_NOTIFIC", "DT_SIN_PRI"]
)

date_symptom_col = first_existing_column(
    cols,
    ["DT_SIN_PRI", "DT_NOTIFIC"]
)

mun_col = first_existing_column(
    cols,
    ["ID_MN_RESI", "ID_MUNICIP"]
)

uf_col = first_existing_column(
    cols,
    ["SG_UF_NOT", "SG_UF"]
)

class_col = first_existing_column(
    cols,
    ["CLASSI_FIN"]
)

evolution_col = first_existing_column(
    cols,
    ["EVOLUCAO"]
)

week_col = first_existing_column(
    cols,
    ["SEM_PRI", "SEM_NOT"]
)

sex_col = first_existing_column(
    cols,
    ["CS_SEXO", "SEXO"]
)

age_col = first_existing_column(
    cols,
    ["NU_IDADE_N", "NU_IDADE"]
)

age_type_col = first_existing_column(
    cols,
    ["TP_IDADE"]
)

hospital_col = first_existing_column(
    cols,
    ["HOSPITALIZ"]
)

race_col = first_existing_column(
    cols,
    ["CS_RACA"]
)

criterion_col = first_existing_column(
    cols,
    ["CRITERIO"]
)

print("=" * 80)
print("[SILVER] COLUNAS IDENTIFICADAS")
print("=" * 80)
print(f"Data notificação       : {date_col}")
print(f"Data sintomas          : {date_symptom_col}")
print(f"Município residência   : {mun_col}")
print(f"UF                     : {uf_col}")
print(f"Classificação final    : {class_col}")
print(f"Evolução               : {evolution_col}")
print(f"Semana epidemiológica  : {week_col}")
print(f"Sexo                   : {sex_col}")
print(f"Idade                  : {age_col}")
print(f"Tipo da idade          : {age_type_col}")
print(f"Hospitalização         : {hospital_col}")
print(f"Raça/cor               : {race_col}")
print(f"Critério confirmação   : {criterion_col}")
print("=" * 80)

# COMMAND ----------

# DBTITLE 1,19. CONSTRUÇÃO DA SILVER
# ==============================================================================
# 19. CONSTRUÇÃO DA SILVER
# ==============================================================================

df_silver = (
    df_mg_bronze

    .withColumn(
        "DT_NOTIFIC_Parsed",
        parse_date_flexible(
            df_mg_bronze,
            date_col
        )
    )

    .withColumn(
        "DT_SIN_PRI_Parsed",
        parse_date_flexible(
            df_mg_bronze,
            date_symptom_col
        )
    )

    .withColumn(
        "CLASSI_FIN_Int",
        safe_int(class_col)
        if class_col
        else F.lit(None).cast(IntegerType())
    )

    .withColumn(
        "EVOLUCAO_Int",
        safe_int(evolution_col)
        if evolution_col
        else F.lit(None).cast(IntegerType())
    )

    .withColumn(
        "SEM_PRI_Int",
        safe_int(week_col)
        if week_col
        else F.lit(None).cast(IntegerType())
    )

    # SINAN ID_MN_RESI é código IBGE de 6 dígitos (às vezes vem com 7).
    # CORREÇÃO: antes usava lpad(..., 7) + substring(1, 6), o que transformava
    # "310620" (BH) em "031062" e quebrava o cruzamento com o IBGE.
    # Agora: códigos de 7 dígitos perdem o dígito verificador; os de 6 ficam iguais.
    .withColumn(
        "ID_MN_RESI_CODIGO",
        F.when(
            F.length(
                F.regexp_replace(F.trim(F.col(mun_col).cast("string")), "[^0-9]", "")
            ) >= 6
            if mun_col
            else F.lit(False),
            F.substring(
                F.lpad(
                    F.regexp_replace(
                        F.trim(F.col(mun_col).cast("string")),
                        "[^0-9]",
                        ""
                    ),
                    6,
                    "0"
                ),
                1,
                6
            )
        ).otherwise(F.lit(None).cast("string"))
        if mun_col
        else F.lit(None).cast("string")
    )

    .withColumn(
        "CS_SEXO_PADRAO",
        F.when(
            F.col(sex_col).isNull()
            if sex_col
            else F.lit(True),
            "I"
        )
        .otherwise(
            F.upper(
                F.trim(
                    F.col(sex_col).cast("string")
                )
            )
        )
        if sex_col
        else F.lit("I")
    )

    .withColumn(
        "CS_RACA_PADRAO",
        F.upper(
            F.trim(
                F.col(race_col).cast("string")
            )
        )
        if race_col
        else F.lit("9")
    )

    .withColumn(
        "CRITERIO_Int",
        safe_int(criterion_col)
        if criterion_col
        else F.lit(None).cast(IntegerType())
    )

    .withColumn(
        "HOSPITALIZ_Int",
        safe_int(hospital_col)
        if hospital_col
        else F.lit(None).cast(IntegerType())
    )
)

# COMMAND ----------

# DBTITLE 1,20. IDADE CORRETAMENTE DECODIFICADA
# ==============================================================================
# 20. IDADE CORRETAMENTE DECODIFICADA
#
# A variável NU_IDADE_N do SINAN usa o primeiro dígito para indicar a unidade:
# 1 = hora
# 2 = dia
# 3 = mês
# 4 = ano
#
# Quando TP_IDADE existe, ele é usado como fonte principal.
# ==============================================================================

if age_col:

    idade_raw = safe_int(age_col)

    idade_unit_from_code = (
        F.when(
            F.abs(idade_raw).between(100, 999),
            F.floor(
                F.abs(idade_raw) / F.lit(100)
            )
        )
        .otherwise(
            F.floor(
                F.abs(idade_raw) / F.lit(1000)
            )
        )
        .cast("int")
    )

    idade_value_from_code = (
        F.when(
            (
                F.abs(idade_raw).between(100, 999)
                &
                F.floor(F.abs(idade_raw) / F.lit(100)).isin(1, 2, 3, 4)
            ),
            F.abs(idade_raw) % F.lit(100)
        )
        .when(
            F.abs(idade_raw) >= 1000,
            F.abs(idade_raw) % F.lit(1000)
        )
        .otherwise(
            F.abs(idade_raw)
        )
        .cast("double")
    )

    if age_type_col:

        idade_type = safe_int(age_type_col)

        idade_unit = F.when(
            idade_type.isin(1, 2, 3, 4),
            idade_type
        ).otherwise(
            idade_unit_from_code
        )

    else:

        idade_unit = idade_unit_from_code

    df_silver = (
        df_silver

        .withColumn(
            "idade_tipo",
            idade_unit
        )

        .withColumn(
            "idade_valor",
            idade_value_from_code
        )

        .withColumn(
            "idade_anos",
            F.when(
                F.col("idade_tipo") == 4,
                F.col("idade_valor")
            )
            .when(
                F.col("idade_tipo") == 3,
                F.col("idade_valor") / 12.0
            )
            .when(
                F.col("idade_tipo") == 2,
                F.col("idade_valor") / 365.25
            )
            .when(
                F.col("idade_tipo") == 1,
                F.col("idade_valor") / 8766.0
            )
        )
    )

else:

    df_silver = (
        df_silver
        .withColumn(
            "idade_tipo",
            F.lit(None).cast("int")
        )
        .withColumn(
            "idade_valor",
            F.lit(None).cast("double")
        )
        .withColumn(
            "idade_anos",
            F.lit(None).cast("double")
        )
    )

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,21. VARIÁVEIS TEMPORAIS
# ==============================================================================
# 21. VARIÁVEIS TEMPORAIS
# ==============================================================================

df_silver = (
    df_silver

    .withColumn(
        "ano_notificacao",
        F.year("DT_NOTIFIC_Parsed")
    )

    .withColumn(
        "mes_notificacao",
        F.month("DT_NOTIFIC_Parsed")
    )

    .withColumn(
        "mes_nome",
        F.date_format(
            "DT_NOTIFIC_Parsed",
            "MMMM"
        )
    )

    .withColumn(
        "ano_semana",
        F.coalesce(
            F.year("DT_SIN_PRI_Parsed"),
            F.year("DT_NOTIFIC_Parsed"),
            F.col("_source_year").cast("int")
        )
    )
    .withColumn(
        "SEM_PRI_Int",
        F.coalesce(
            F.col("SEM_PRI_Int"),
            F.when(
                F.col("DT_SIN_PRI_Parsed").isNotNull(),
                F.weekofyear("DT_SIN_PRI_Parsed")
            ),
            F.when(
                F.col("DT_NOTIFIC_Parsed").isNotNull(),
                F.weekofyear("DT_NOTIFIC_Parsed")
            )
        ).cast("int")
    )
)

# COMMAND ----------

# DBTITLE 1,22. INDICADORES DERIVADOS
# ==============================================================================
# 22. INDICADORES DERIVADOS
# ==============================================================================

# Classificação oficial do SINAN:
# 5  = Descartado
# 10 = Dengue
# 11 = Dengue com sinais de alarme
# 12 = Dengue grave
# 13 = Chikungunya
# Para chikungunya e zika os códigos vêm de CFG_AGRAVO (widget "agravo").
# O rótulo de cada código também vem de lá; para dengue é exatamente o mesmo
# texto das versões anteriores (inclusive 8 = Inconclusivo).

EXPR_CLASSIFICACAO = None
for _cod, _rot in CFG_AGRAVO["rotulos"].items():
    _cond = F.col("CLASSI_FIN_Int") == _cod
    EXPR_CLASSIFICACAO = (
        F.when(_cond, _rot) if EXPR_CLASSIFICACAO is None
        else EXPR_CLASSIFICACAO.when(_cond, _rot)
    )
EXPR_CLASSIFICACAO = EXPR_CLASSIFICACAO.otherwise("Não informado")

df_silver = (
    df_silver

    .withColumn(
        "flag_notificado",
        F.lit(1)
    )

    .withColumn(
        "flag_confirmado",
        F.when(
            F.col("CLASSI_FIN_Int").isin(*CFG_AGRAVO["confirmado"]),
            1
        ).otherwise(0)
    )

    .withColumn(
        "flag_dengue_classica",
        F.when(
            F.col("CLASSI_FIN_Int") == 10,
            1
        ).otherwise(0)
    )

    .withColumn(
        "flag_sinais_alarme",
        F.when(
            F.col("CLASSI_FIN_Int") == 11,
            1
        ).otherwise(0)
    )

    .withColumn(
        "flag_dengue_grave",
        F.when(
            F.col("CLASSI_FIN_Int") == 12,
            1
        ).otherwise(0)
    )

    .withColumn(
        "flag_descartado",
        F.when(
            F.col("CLASSI_FIN_Int").isin(*CFG_AGRAVO["descartado"]),
            1
        ).otherwise(0)
    )

    .withColumn(
        "flag_chikungunya",
        F.when(
            F.col("CLASSI_FIN_Int") == 13,
            1
        ).otherwise(0)
    )

    .withColumn(
        "flag_obito",
        F.when(
            F.col("EVOLUCAO_Int") == 2,
            1
        ).otherwise(0)
    )

    .withColumn(
        "flag_obito_outras_causas",
        F.when(
            F.col("EVOLUCAO_Int") == 3,
            1
        ).otherwise(0)
    )

    .withColumn(
        "flag_obito_investigacao",
        F.when(
            F.col("EVOLUCAO_Int") == 4,
            1
        ).otherwise(0)
    )

    .withColumn(
        "flag_hospitalizado",
        F.when(
            F.col("HOSPITALIZ_Int") == 1,
            1
        )
        .when(
            F.upper(
                F.trim(
                    F.col(hospital_col).cast("string")
                )
            ).isin("SIM", "S"),
            1
        )
        .otherwise(0)
        if hospital_col
        else F.lit(0)
    )

    .withColumn("classificacao_nome", EXPR_CLASSIFICACAO)

    .withColumn(
        "sexo_nome",
        F.when(
            F.col("CS_SEXO_PADRAO") == "M",
            "Masculino"
        )
        .when(
            F.col("CS_SEXO_PADRAO") == "F",
            "Feminino"
        )
        .otherwise("Ignorado")
    )

    .withColumn(
        "faixa_etaria",
        F.when(
            F.col("idade_anos").isNull(),
            "Ignorada"
        )
        .when(
            F.col("idade_anos") < 1,
            "Menor de 1 ano"
        )
        .when(
            F.col("idade_anos") < 5,
            "01-04 anos"
        )
        .when(
            F.col("idade_anos") < 10,
            "05-09 anos"
        )
        .when(
            F.col("idade_anos") < 20,
            "10-19 anos"
        )
        .when(
            F.col("idade_anos") < 30,
            "20-29 anos"
        )
        .when(
            F.col("idade_anos") < 40,
            "30-39 anos"
        )
        .when(
            F.col("idade_anos") < 50,
            "40-49 anos"
        )
        .when(
            F.col("idade_anos") < 60,
            "50-59 anos"
        )
        .when(
            F.col("idade_anos") < 70,
            "60-69 anos"
        )
        .when(
            F.col("idade_anos") < 80,
            "70-79 anos"
        )
        .otherwise("80 anos ou mais")
    )
)

# COMMAND ----------

# DBTITLE 1,22b. PADRONIZAÇÃO CLÍNICA (sintomas, comorbidades, sinais de alarme)
# ==============================================================================
# 22b. PADRONIZAÇÃO CLÍNICA E DATA DE DISPONIBILIDADE DO REGISTRO
# ==============================================================================
# Os campos clínicos do SINAN vêm como texto "1" (sim) / "2" (não) / outros
# (ignorado). Aqui viram indicadores 1 / 0 / NULL com nome padronizado
# (sint_febre, comorb_diabetes, alarme_sangramento...). NULL = não informado,
# e NÃO é tratado como "não": isso mantém a prevalência correta.
#
# DT_DISPONIVEL = quando o registro passa a existir na base: o maior entre a
# data de digitação (DT_DIGITA) e a de notificação. Se DT_DIGITA não existir
# no arquivo, usa a notificação. É a base do nowcasting (seção 39.5c).
# ==============================================================================

def flag_sim_nao(coluna):
    valor = F.trim(F.col(coluna).cast("string"))
    return F.when(valor == "1", F.lit(1)).when(valor == "2", F.lit(0))


for _nome, _col in SINTOMAS.items():
    if _col in df_silver.columns:
        df_silver = df_silver.withColumn(f"sint_{_nome}", flag_sim_nao(_col))

for _nome, _col in COMORBIDADES.items():
    if _col in df_silver.columns:
        df_silver = df_silver.withColumn(f"comorb_{_nome}", flag_sim_nao(_col))

for _nome, _col in SINAIS_ALARME.items():
    if _col in df_silver.columns:
        df_silver = df_silver.withColumn(f"alarme_{_nome}", flag_sim_nao(_col))

# Gestação: 1-4 = trimestres/idade gestacional ignorada, 5 = não gestante,
# 6 = não se aplica, 9 = ignorado. Só mulheres de 10 a 49 anos entram na análise.
if "CS_GESTANT" in df_silver.columns:
    _gest = F.trim(F.col("CS_GESTANT").cast("string"))
    df_silver = df_silver.withColumn(
        "comorb_gestante",
        F.when(
            (F.col("sexo_nome") == "Feminino")
            & F.col("idade_anos").between(10, 49)
            & _gest.isin("1", "2", "3", "4"),
            F.lit(1)
        ).when(
            (F.col("sexo_nome") == "Feminino")
            & F.col("idade_anos").between(10, 49)
            & (_gest == "5"),
            F.lit(0)
        )
    )

df_silver = (
    df_silver
    .withColumn("DT_DIGITA_Parsed", parse_date_flexible(df_silver, "DT_DIGITA"))
    .withColumn(
        "DT_DISPONIVEL",
        F.greatest(F.col("DT_DIGITA_Parsed"), F.col("DT_NOTIFIC_Parsed"))
    )
    # Marcação de duplicidade feita pelo próprio SINAN (1 = duplicada)
    .withColumn(
        "flag_duplicado_sinan",
        F.when(
            F.trim(F.col("NDUPLIC_N").cast("string")) == "1", F.lit(1)
        ).otherwise(F.lit(0))
        if "NDUPLIC_N" in df_silver.columns
        else F.lit(0)
    )
)

print(
    "[SILVER] Campos clínicos padronizados: "
    f"{sum(1 for c in df_silver.columns if c.startswith(('sint_', 'comorb_', 'alarme_')))} indicadores."
)

# COMMAND ----------

# DBTITLE 1,22c. DECODIFICAÇÃO COMPLETA DA NOTIFICAÇÃO
# ==============================================================================
# 22c. DECODIFICAÇÃO COMPLETA DA FICHA DE NOTIFICAÇÃO (SINAN dengue)
# ==============================================================================
# Aproveita os campos da ficha que ainda não eram usados: critério de
# confirmação, laboratório (IgM, NS1, isolamento viral, RT-PCR, sorotipo),
# local provável de infecção (autóctone ou importado), escolaridade, datas de
# internação/óbito/encerramento/investigação, sinais de gravidade e
# manifestações hemorrágicas, e os tempos entre os eventos.
# Códigos conforme o dicionário de dados do SINAN-dengue; confira em caso de
# dúvida. Valor fora da lista vira "Não informado". Colunas ausentes em algum
# ano ficam nulas, então o código roda com arquivos de anos diferentes.
# ==============================================================================

def _txt(coluna):
    """Texto limpo da coluna, ou NULL se ela não existir no arquivo."""
    if coluna in df_silver.columns:
        return F.trim(F.col(coluna).cast("string"))
    return F.lit(None).cast("string")


def decodificar(coluna, mapa, padrao="Não informado"):
    """Troca o código pelo rótulo. Aceita '1' e '01' como o mesmo código."""
    valor = _txt(coluna)
    valor = F.regexp_replace(valor, r"\.0+$", "")
    valor = F.when(valor.rlike(r"^0[0-9]$"), F.regexp_replace(valor, r"^0", "")).otherwise(valor)
    expr = None
    for cod, rotulo in mapa.items():
        cond = valor == str(cod)
        expr = F.when(cond, rotulo) if expr is None else expr.when(cond, rotulo)
    return expr.otherwise(padrao)


MAPA_RESULTADO_LAB = {"1": "Positivo/Reagente", "2": "Negativo/Não reagente",
                      "3": "Inconclusivo", "4": "Não realizado"}
MAPA_ESCOLARIDADE = {
    "0": "Analfabeto", "1": "1ª a 4ª série incompleta", "2": "4ª série completa",
    "3": "5ª a 8ª série incompleta", "4": "Ensino fundamental completo",
    "5": "Ensino médio incompleto", "6": "Ensino médio completo",
    "7": "Superior incompleto", "8": "Superior completo",
    "9": "Ignorado", "10": "Não se aplica",
}

df_silver = (
    df_silver
    .withColumn("raca_nome", decodificar(
        "CS_RACA_PADRAO",
        {"1": "Branca", "2": "Preta", "3": "Amarela", "4": "Parda",
         "5": "Indígena", "9": "Ignorado"}, "Ignorado"))
    .withColumn("escolaridade_nome", decodificar("CS_ESCOL_N", MAPA_ESCOLARIDADE))
    .withColumn("criterio_nome", decodificar(
        "CRITERIO",
        {"1": "Laboratorial", "2": "Clínico-epidemiológico", "3": "Em investigação"}))
    .withColumn("evolucao_nome", decodificar(
        "EVOLUCAO",
        {"1": "Cura", "2": "Óbito pelo agravo", "3": "Óbito por outras causas",
         "4": "Óbito em investigação", "9": "Ignorado"}))
    .withColumn("hospitalizado_nome", decodificar(
        "HOSPITALIZ", {"1": "Sim", "2": "Não", "9": "Ignorado"}))
    # Local provável de infecção
    .withColumn("autoctone_nome", decodificar(
        "TPAUTOCTO", {"1": "Sim", "2": "Não", "3": "Indeterminado"}))
    .withColumn("uf_infeccao", _txt("COUFINF"))
    .withColumn("municipio_infeccao_codigo", F.substring(_txt("COMUNINF"), 1, 6))
    .withColumn("municipio_notificacao_codigo", F.substring(_txt("ID_MUNICIP"), 1, 6))
    .withColumn("regional_saude_residencia", _txt("ID_RG_RESI"))
    .withColumn("regional_saude_notificacao", _txt("ID_REGIONA"))
    .withColumn("unidade_notificadora_cnes", _txt("ID_UNIDADE"))
    # Laboratório
    .withColumn("lab_igm", decodificar("RESUL_SORO", MAPA_RESULTADO_LAB, "Não informado"))
    .withColumn("lab_ns1", decodificar("RESUL_NS1", MAPA_RESULTADO_LAB, "Não informado"))
    .withColumn("lab_isolamento_viral", decodificar("RESUL_VI_N", MAPA_RESULTADO_LAB, "Não informado"))
    .withColumn("lab_rtpcr", decodificar("RESUL_PCR_", MAPA_RESULTADO_LAB, "Não informado"))
    .withColumn("lab_histopatologia", decodificar("HISTOPA_N", MAPA_RESULTADO_LAB, "Não informado"))
    .withColumn("lab_imunohistoquimica", decodificar("IMUNOH_N", MAPA_RESULTADO_LAB, "Não informado"))
    .withColumn("sorotipo", decodificar(
        "SOROTIPO", {"1": "DENV-1", "2": "DENV-2", "3": "DENV-3", "4": "DENV-4"},
        "Não informado"))
    # Datas adicionais
    .withColumn("DT_INTERNA_Parsed", parse_date_flexible(df_silver, "DT_INTERNA"))
    .withColumn("DT_OBITO_Parsed", parse_date_flexible(df_silver, "DT_OBITO"))
    .withColumn("DT_ENCERRA_Parsed", parse_date_flexible(df_silver, "DT_ENCERRA"))
    .withColumn("DT_INVEST_Parsed", parse_date_flexible(df_silver, "DT_INVEST"))
    .withColumn("DT_ALRM_Parsed", parse_date_flexible(df_silver, "DT_ALRM"))
    .withColumn("DT_GRAV_Parsed", parse_date_flexible(df_silver, "DT_GRAV"))
)

# Teste laboratorial positivo para qualquer método direto ou sorológico
df_silver = df_silver.withColumn(
    "lab_algum_positivo",
    F.when(
        (F.col("lab_igm") == "Positivo/Reagente")
        | (F.col("lab_ns1") == "Positivo/Reagente")
        | (F.col("lab_isolamento_viral") == "Positivo/Reagente")
        | (F.col("lab_rtpcr") == "Positivo/Reagente"),
        1
    ).otherwise(0)
)

# Sinais de gravidade (GRAV_*) e manifestações hemorrágicas
SINAIS_GRAVIDADE = {
    "pulso_fraco": "GRAV_PULSO", "convulsao": "GRAV_CONV", "enchimento_capilar": "GRAV_ENCH",
    "insuf_respiratoria": "GRAV_INSUF", "taquicardia": "GRAV_TAQUI", "extremidades_frias": "GRAV_EXTRE",
    "hipotensao": "GRAV_HIPOT", "hematemese": "GRAV_HEMAT", "melena": "GRAV_MELEN",
    "metrorragia": "GRAV_METRO", "sangramento": "GRAV_SANG", "ast_alt_1000": "GRAV_AST",
    "miocardite": "GRAV_MIOC", "consciencia_alterada": "GRAV_CONSC", "outros_orgaos": "GRAV_ORGAO",
}
MANIFESTACOES_HEMORRAGICAS = {
    "epistaxe": "EPISTAXE", "gengivorragia": "GENGIVO", "metrorragia": "METRO",
    "petequias": "PETEQUIAS", "hematuria": "HEMATURA", "sangramento_outros": "SANGRAM",
    "prova_laco_positiva": "LACO_N", "alguma_manifestacao": "MANI_HEMOR",
}
for _n, _c in SINAIS_GRAVIDADE.items():
    if _c in df_silver.columns:
        df_silver = df_silver.withColumn(f"grav_{_n}", flag_sim_nao(_c))
for _n, _c in MANIFESTACOES_HEMORRAGICAS.items():
    if _c in df_silver.columns:
        df_silver = df_silver.withColumn(f"hemor_{_n}", flag_sim_nao(_c))

# Tempos entre eventos, em dias. Valores negativos ou absurdos viram NULL
# (erro de digitação de data), para não distorcer medianas.
def _dias(fim, ini, maximo=365):
    d = F.datediff(F.col(fim), F.col(ini))
    return F.when((d >= 0) & (d <= maximo), d)


df_silver = (
    df_silver
    .withColumn("dias_sintoma_notificacao", _dias("DT_NOTIFIC_Parsed", "DT_SIN_PRI_Parsed", 90))
    .withColumn("dias_sintoma_internacao", _dias("DT_INTERNA_Parsed", "DT_SIN_PRI_Parsed", 90))
    .withColumn("dias_sintoma_obito", _dias("DT_OBITO_Parsed", "DT_SIN_PRI_Parsed", 365))
    .withColumn("dias_notificacao_encerramento", _dias("DT_ENCERRA_Parsed", "DT_NOTIFIC_Parsed", 365))
    .withColumn("dias_sintoma_alarme", _dias("DT_ALRM_Parsed", "DT_SIN_PRI_Parsed", 30))
    .withColumn("dias_sintoma_gravidade", _dias("DT_GRAV_Parsed", "DT_SIN_PRI_Parsed", 30))
)

print(
    "[SILVER] Decodificação completa: "
    f"{sum(1 for c in df_silver.columns if c.startswith(('lab_','grav_','hemor_','dias_')))} "
    "campos adicionais (laboratório, gravidade, hemorragia e tempos)."
)

# COMMAND ----------

# DBTITLE 1,23. SALVAR SILVER
# ==============================================================================
# 23. SALVAR SILVER
# ==============================================================================

print(
    "[SILVER] Salvando somente as partições dos anos alterados..."
)

# ------------------------------------------------------------------------------
# Verifica se existem anos alterados
# ------------------------------------------------------------------------------

if not changed_years:
    print("[SILVER] Nenhum ano alterado. Nada será gravado.")

else:

    # --------------------------------------------------------------------------
    # Condição usada para substituir somente os anos alterados
    # --------------------------------------------------------------------------

    silver_replace_where = "_source_year IN ({})".format(
        ",".join(str(int(y)) for y in changed_years)
    )

    # --------------------------------------------------------------------------
    # Se a tabela Silver já existe
    # --------------------------------------------------------------------------

    if spark.catalog.tableExists(SILVER_TABLE):

        print(f"[SILVER] Tabela existente: {SILVER_TABLE}")

        # ----------------------------------------------------------------------
        # Obtém o schema atual da tabela Silver
        # ----------------------------------------------------------------------

        silver_schema = spark.table(SILVER_TABLE).schema

        silver_columns = [field.name for field in silver_schema]

        print(
            "[SILVER] Colunas existentes:",
            len(silver_columns)
        )

        # ----------------------------------------------------------------------
        # Verifica se todas as colunas da tabela existem no DataFrame
        # ----------------------------------------------------------------------

        missing_columns = [
            c for c in silver_columns
            if c not in df_silver.columns
        ]

        extra_columns = [
            c for c in df_silver.columns
            if c not in silver_columns
        ]

        anos_reprocessados = {int(y) for y in changed_years}
        if "_source_year" not in silver_columns:
            # Silver de uma versão antiga do notebook (sem a coluna de partição):
            # não dá para substituir por ano; reescreve a tabela inteira.
            print(
                "[SILVER][WARN] A Silver existente não tem _source_year (versão antiga). "
                "Será reescrita por completo com os anos processados agora. Se algum ano "
                "faltar, rode novamente com forcar_reprocessamento = sim."
            )
            reescrita_total = True
        else:
            anos_na_tabela = {
                int(r[0]) for r in
                spark.table(SILVER_TABLE).select("_source_year").distinct().collect()
                if r[0] is not None
            }
            # Forçado = reconstruir com os anos disponíveis agora (também remove
            # anos de uma rodada anterior com ano_inicio_fonte diferente).
            reescrita_total = (
                anos_na_tabela.issubset(anos_reprocessados) or FORCAR_REPROCESSAMENTO
            )

        if reescrita_total:
            # ------------------------------------------------------------------
            # Todos os anos da tabela estão sendo reprocessados (mudança de
            # versão, widget "forçar" ou primeira carga): reescreve a Silver
            # inteira com o schema NOVO. Colunas de versões antigas do
            # notebook (ex.: NU_IDADE_N_Int, ID_MN_RESI_Int) são descartadas.
            # ------------------------------------------------------------------
            if missing_columns or extra_columns:
                print(
                    "[SILVER] Schema mudou. Removidas: "
                    f"{missing_columns or 'nenhuma'} | Novas: {extra_columns or 'nenhuma'}"
                )
            print("[SILVER] Reescrita completa da tabela (todos os anos).")

            (
                df_silver
                .write
                .format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .partitionBy("_source_year")
                .saveAsTable(SILVER_TABLE)
            )

        else:
            # ------------------------------------------------------------------
            # Atualização parcial (só alguns anos): mantém o schema da tabela.
            # Colunas antigas que o código não gera mais entram como nulas;
            # colunas novas são adicionadas via mergeSchema.
            # ------------------------------------------------------------------
            if missing_columns:
                print(
                    "[SILVER][WARN] Colunas antigas preenchidas com nulo nos anos "
                    f"reprocessados: {missing_columns}"
                )

            tipos = {f.name: f.dataType for f in silver_schema}
            df_silver_aligned = df_silver.select(
                *[
                    (F.col(c).cast(tipos[c]) if c in df_silver.columns
                     else F.lit(None).cast(tipos[c])).alias(c)
                    for c in silver_columns
                ],
                *extra_columns
            )

            (
                df_silver_aligned
                .write
                .format("delta")
                .mode("overwrite")
                .option("replaceWhere", silver_replace_where)
                .option("mergeSchema", "true")
                .saveAsTable(SILVER_TABLE)
            )

        print(
            "[SILVER] Partições atualizadas:",
            changed_years
        )

    # --------------------------------------------------------------------------
    # Criação inicial da tabela Silver
    # --------------------------------------------------------------------------

    else:

        print(
            "[SILVER] Tabela não existe. Criando tabela Silver..."
        )

        (
            df_silver
            .write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("_source_year")
            .saveAsTable(SILVER_TABLE)
        )

        print(
            "[SILVER] Tabela criada com sucesso."
        )

if changed_years:
    spark.sql(
        f"ALTER TABLE {SILVER_TABLE} "
        f"SET TBLPROPERTIES ('pipeline.versao' = '{PIPELINE_VERSION}')"
    )
    # Registra a versão da fonte (SHA-256) que entrou na Silver deste schema
    _proc_atual = {}
    if spark.catalog.tableExists(PROCESSADO_TABLE) and not FORCAR_REPROCESSAMENTO:
        _proc_atual = {int(r["year"]): r["sha256"] for r in spark.table(PROCESSADO_TABLE).collect()}
    _sha_agora = sha_atual_por_ano()
    for _ano, _sha in _sha_agora.items():
        if _ano in changed_years or _ano not in _proc_atual:
            _proc_atual[_ano] = _sha
    _proc_atual = {a: h for a, h in _proc_atual.items() if a in _sha_agora}
    (
        spark.createDataFrame(
            [(int(a), h, datetime.now(timezone.utc)) for a, h in sorted(_proc_atual.items())],
            "year int, sha256 string, processado_em timestamp"
        )
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(PROCESSADO_TABLE)
    )

print("[SILVER] Concluída.")

# COMMAND ----------

# DBTITLE 1,24. RECARREGAR SILVER
# ==============================================================================
# 24. RECARREGAR SILVER
# ==============================================================================

df_silver_persisted = spark.table(SILVER_TABLE)

registros_silver = df_silver_persisted.count()

print(
    f"[SILVER] Registros: "
    f"{registros_silver:,}"
)

# COMMAND ----------

# DBTITLE 1,Registrar métrica real da camada Silver
t_silver_duration = time.perf_counter() - t_start_silver

registrar_metrica(RUN_ID, "silver", t_silver_duration, registros_silver)

# COMMAND ----------

# DBTITLE 1,Iniciar cronômetro da dimensão IBGE
# A dimensão de população depende da API do IBGE (rede, retentativas com
# espera). Ela tem cronômetro próprio para não contaminar o tempo da Gold.
t_start_ibge = time.perf_counter()

# COMMAND ----------

# DBTITLE 1,25. DIMENSÃO MUNICÍPIOS + POPULAÇÃO IBGE
# ==============================================================================
# 25. DIMENSÃO MUNICÍPIOS + POPULAÇÃO IBGE
# ==============================================================================
# Fontes oficiais (API de Agregados v3 do IBGE / SIDRA):
#
#   * Tabela 6579 (EstimaPop), variável 9324 – população residente estimada
#     (1º de julho). Existe para 2021, 2024, 2025, 2026...  NÃO existe para
#     2022 e 2023 – pedir esses anos à tabela 6579 é o que provocava HTTP 500.
#   * Tabela 4709 (Censo 2022), variável 93 – população residente em 2022.
#   * 2023: o IBGE não publicou estimativa municipal. Usamos interpolação
#     geométrica entre o Censo 2022 e a estimativa 2024 (indicado na coluna
#     fonte_populacao, para ficar transparente no TCC/artigo).
#   * Anos ainda não publicados: repete o último ano disponível (também
#     indicado em fonte_populacao).
#
# Fallback manual: se a API estiver fora do ar, coloque um CSV em
#   /Volumes/<catalogo>/dengue_mg/raw/ibge/populacao_municipios.csv
# com as colunas  municipio_codigo_ibge;ano;populacao  (6 ou 7 dígitos).
# Valores do CSV têm prioridade sobre a API.
#
# Se nada puder ser obtido, a dimensão já existente NÃO é sobrescrita.
# ==============================================================================

import re
import csv as _csv

POPULATION_TABLE = f"{CATALOG}.{SCHEMA}.dim_municipio_populacao"
POPULATION_SEXO_TABLE = f"{CATALOG}.{SCHEMA}.dim_populacao_sexo_uf"

IBGE_API_V3 = "https://servicodados.ibge.gov.br/api/v3/agregados"
IBGE_API_SIDRA = "https://apisidra.ibge.gov.br/values"
IBGE_LOCALIDADES_URL = (
    "https://servicodados.ibge.gov.br/api/v1/localidades/estados/"
    f"{UF_CODIGO_IBGE}/municipios"
)

IBGE_DIR = os.path.join(VOLUME_PATH, "ibge")
IBGE_CSV_MANUAL = os.path.join(IBGE_DIR, "populacao_municipios.csv")
os.makedirs(IBGE_DIR, exist_ok=True)

# Inclui o ano anterior ao início: casos das primeiras semanas epidemiológicas
# do arquivo de 2022 podem pertencer ao ano epidemiológico de 2021.
POPULATION_YEARS = list(range(START_YEAR - 1, END_YEAR + 1))

ANO_CENSO = 2022
ANOS_SEM_ESTIMATIVA = {2007, 2010, 2022, 2023}  # não existem na tabela 6579


def _bundles_ca_candidatos():
    """CAs alternativos (verificação de certificado SEMPRE ligada)."""
    candidatos = []
    for var in ("REQUESTS_CA_BUNDLE", "SSL_CERT_FILE"):
        if os.environ.get(var):
            candidatos.append(os.environ[var])
    candidatos += [
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
    ]
    try:
        import certifi
        candidatos.append(certifi.where())
    except Exception:
        pass
    vistos = []
    for c in candidatos:
        if c and os.path.exists(c) and c not in vistos:
            vistos.append(c)
    return vistos


_IBGE_SSL_AVISADO = False
# Se o IBGE não responder (timeout de conexão), as próximas chamadas desta
# execução nem são tentadas: sem isso, cada uma das ~15 consultas esperaria
# 4 x 120 s antes de desistir.
_IBGE_FORA_DO_AR = False
_IBGE_CA_OK = None  # bundle que funcionou (reaproveitado nas próximas chamadas)


def http_get_json(url, tentativas=4, timeout=(15, 120)):
    """GET com retentativas e backoff para a API do IBGE (que oscila bastante).
    Em erro de certificado SSL tenta outros bundles de CA instalados no cluster
    (sem desligar a verificação). Se nenhum funcionar, não insiste: use o CSV
    manual ibge/populacao_municipios.csv."""
    global _IBGE_SSL_AVISADO, _IBGE_CA_OK, _IBGE_FORA_DO_AR
    if _IBGE_FORA_DO_AR:
        return None
    ultimo_erro = None
    falhas_conexao = 0
    for tentativa in range(1, tentativas + 1):
        try:
            verify = _IBGE_CA_OK if _IBGE_CA_OK else True
            try:
                r = requests.get(url, headers=HEADERS, timeout=timeout, verify=verify)
            except requests.exceptions.SSLError as e_ssl:
                r = None
                for bundle in _bundles_ca_candidatos():
                    try:
                        r = requests.get(url, headers=HEADERS, timeout=timeout, verify=bundle)
                        _IBGE_CA_OK = bundle
                        break
                    except requests.exceptions.SSLError:
                        continue
                if r is None:
                    if not _IBGE_SSL_AVISADO:
                        print(
                            "[IBGE][WARN] O cluster não consegue validar o certificado SSL "
                            "do IBGE. A verificação NÃO foi desligada. Use o CSV manual "
                            f"{IBGE_CSV_MANUAL} (municipio_codigo_ibge;ano;populacao"
                            "[;municipio_nome]) ou peça ao administrador para instalar a "
                            "cadeia de CA no cluster."
                        )
                        _IBGE_SSL_AVISADO = True
                    ultimo_erro = "SSL: " + str(e_ssl)[:120]
                    break  # sem sentido repetir
            if r.status_code == 200:
                return r.json()
            ultimo_erro = f"HTTP {r.status_code}"
            # 4xx (exceto 429) não melhora tentando de novo
            if 400 <= r.status_code < 500 and r.status_code != 429:
                break
        except (requests.exceptions.ConnectTimeout, requests.exceptions.ConnectionError) as e:
            ultimo_erro = str(e)[:200]
            falhas_conexao += 1
            if falhas_conexao >= 2:
                _IBGE_FORA_DO_AR = True
                print(
                    "[IBGE][WARN] O IBGE não respondeu (timeout de conexão). As demais "
                    "consultas desta execução foram puladas; a dimensão de população já "
                    "gravada é mantida. Para não depender da API, use usar_cache_ibge = sim "
                    f"ou o CSV manual {IBGE_CSV_MANUAL}."
                )
                break
        except Exception as e:
            ultimo_erro = str(e)[:200]
        time.sleep(min(2 ** tentativa, 20))
    print(f"[IBGE] Falha em {url}: {ultimo_erro}")
    return None


def to_int_pop(value):
    if value is None:
        return None
    digits = re.sub(r"[^0-9]", "", str(value))
    return int(digits) if digits else None


def ibge_v3(tabela, variavel, periodo, localidades, classificacao=None):
    """Consulta a API de Agregados v3. Retorna lista de
    (codigo_localidade, nome_localidade, categorias{id_class: id_cat}, valor)."""
    url = (
        f"{IBGE_API_V3}/{tabela}/periodos/{periodo}/variaveis/{variavel}"
        f"?localidades={localidades}"
    )
    if classificacao:
        url += f"&classificacao={classificacao}"

    data = http_get_json(url)
    saida = []
    if not data:
        return saida

    for var in data:
        for res in var.get("resultados", []):
            categorias = {}
            for cl in res.get("classificacoes", []) or []:
                cats = list((cl.get("categoria") or {}).keys())
                if cats:
                    categorias[str(cl.get("id"))] = str(cats[0])
            for s in res.get("series", []):
                loc = s.get("localidade", {})
                valor = to_int_pop((s.get("serie") or {}).get(str(periodo)))
                if valor:
                    saida.append(
                        (str(loc.get("id")), loc.get("nome"), categorias, valor)
                    )
    return saida


def sidra_values_municipios(tabela, variavel, ano):
    """Fallback pela API antiga do SIDRA (apisidra.ibge.gov.br)."""
    url = (
        f"{IBGE_API_SIDRA}/t/{tabela}/n6/in%20n3%20{UF_CODIGO_IBGE}"
        f"/v/{variavel}/p/{ano}"
    )
    data = http_get_json(url)
    saida = {}
    if not data or len(data) < 2:
        return saida

    header = data[0]
    chave_mun = next(
        (k for k, v in header.items() if str(v).startswith("Município (Código)")),
        None
    )
    if not chave_mun:
        return saida

    for row in data[1:]:
        valor = to_int_pop(row.get("V"))
        if valor:
            saida[str(row.get(chave_mun))] = valor
    return saida


# --- Espelho automático da população (quando a API do IBGE não responde) -------
# Os mesmos arquivos oficiais do IBGE (Censo 2022 – SIDRA 9514; estimativas –
# SIDRA 6579 e DOU 2024; estimativas TCU 2025, revisão de 13/01/2026), versionados
# no repositório público do pacote brpop (github.com/rfsaldanha/brpop), fixados
# num commit para a execução ser reprodutível. Nomes dos municípios: repositório
# kelvins/municipios-brasileiros. Uma cópia fica no Volume, e as próximas
# execuções não precisam baixar de novo.
ESPELHO_POP_COMMIT = "08137ea140484da72f32e3232a6baf45ccc3156a"
ESPELHO_POP_BASE = (
    f"https://raw.githubusercontent.com/rfsaldanha/brpop/{ESPELHO_POP_COMMIT}/data-raw/ibge/"
)
ESPELHO_POP_ARQUIVOS = [
    "tabela9514.csv",              # Censo 2022
    "tabela6579_v2.csv",           # estimativas 2001-2021
    "estimativa_dou_2024.csv",     # estimativa 2024
    "estimativa_tcu_2025.csv",     # estimativa 2025
]
ESPELHO_NOMES_URL = (
    "https://raw.githubusercontent.com/kelvins/municipios-brasileiros/"
    "503e2f70bbf1b4b7ec0b1f68b09086ccc38fe861/csv/municipios.csv"
)
ESPELHO_DIR = os.path.join(IBGE_DIR, "espelho")


def _texto_espelho(url, nome_local):
    """Lê do Volume se já existir; senão baixa e grava a cópia."""
    os.makedirs(ESPELHO_DIR, exist_ok=True)
    caminho = os.path.join(ESPELHO_DIR, nome_local)
    if os.path.exists(caminho) and os.path.getsize(caminho) > 0:
        with open(caminho, encoding="utf-8-sig") as f:
            return f.read()
    r = requests.get(url, timeout=(15, 120))
    r.raise_for_status()
    texto = r.content.decode("utf-8-sig")
    with open(caminho + ".tmp", "w", encoding="utf-8") as f:
        f.write(texto)
    os.replace(caminho + ".tmp", caminho)
    return texto


def baixar_populacao_espelho(uf_codigo):
    """Retorna ({ano: {codigo_7: pop}}, {codigo_7: nome}, descricao_fonte)."""
    pops, nomes = {}, {}
    uf = str(uf_codigo)
    for arq in ESPELHO_POP_ARQUIVOS:
        try:
            linhas = list(_csv.reader(_texto_espelho(ESPELHO_POP_BASE + arq, arq).splitlines(),
                                      delimiter=";"))
        except Exception as e:
            print(f"[IBGE][espelho] {arq}: {str(e)[:150]}")
            continue
        cab = [c.strip() for c in linhas[0]]
        for row in linhas[1:]:
            if not row or not row[0].startswith(uf):
                continue
            cod = re.sub(r"[^0-9]", "", row[0])
            for j, col in enumerate(cab[1:], start=1):
                ano = to_int_pop(col)
                pop = to_int_pop(row[j]) if j < len(row) else None
                if ano and pop and len(cod) == 7:
                    pops.setdefault(ano, {})[cod] = pop
    try:
        for row in _csv.DictReader(_texto_espelho(ESPELHO_NOMES_URL, "municipios.csv").splitlines()):
            if str(row.get("codigo_uf")) == uf:
                nomes[str(row["codigo_ibge"])] = row["nome"]
    except Exception as e:
        print(f"[IBGE][espelho] nomes: {str(e)[:150]}")
    if pops:
        print(f"[IBGE][espelho] População obtida: "
              f"{ {a: len(v) for a, v in sorted(pops.items())} } | nomes: {len(nomes)}")
    return pops, nomes, "IBGE (arquivos oficiais via espelho brpop/GitHub)"


def populacao_municipios(tabela, variavel, ano):
    """Retorna {codigo_ibge_7: populacao} e {codigo_ibge_7: nome}."""
    pops, nomes = {}, {}
    for cod, nome, _, valor in ibge_v3(
        tabela, variavel, ano, f"N6[N3[{UF_CODIGO_IBGE}]]"
    ):
        pops[cod] = valor
        if nome:
            nomes[cod] = re.sub(r"\s*-\s*[A-Z]{2}$", "", nome)
    if not pops:
        pops = sidra_values_municipios(tabela, variavel, ano)
    return pops, nomes


def _atualizar_dimensao_ibge():
    """Consulta o IBGE e regrava as dimensões de população (municípios e sexo)."""
    # ==============================================================================
    # MUNICÍPIOS (API de Localidades)
    # ==============================================================================

    municipios = {}  # codigo_7 -> nome
    dados_localidades = http_get_json(IBGE_LOCALIDADES_URL)
    for item in dados_localidades or []:
        codigo_7 = str(item.get("id", "")).strip()
        if len(codigo_7) == 7 and item.get("nome"):
            municipios[codigo_7] = item["nome"]

    print(f"[IBGE] Municípios obtidos na API de Localidades: {len(municipios)}")


    # ==============================================================================
    # POPULAÇÃO POR ANO
    # ==============================================================================

    pop_por_ano = {}    # ano -> {codigo_7: populacao}
    fonte_por_ano = {}  # ano -> descrição da fonte

    # 1) Censo 2022
    if ANO_CENSO in POPULATION_YEARS:
        for tabela_censo in ("4709", "4714"):
            pops, nomes = populacao_municipios(tabela_censo, "93", ANO_CENSO)
            if pops:
                pop_por_ano[ANO_CENSO] = pops
                fonte_por_ano[ANO_CENSO] = f"IBGE Censo 2022 (tabela {tabela_censo})"
                for k, v in nomes.items():
                    municipios.setdefault(k, v)
                break

    # 2) Estimativas anuais (tabela 6579)
    for ano in POPULATION_YEARS:
        if ano in ANOS_SEM_ESTIMATIVA:
            continue
        pops, nomes = populacao_municipios("6579", "9324", ano)
        if pops:
            pop_por_ano[ano] = pops
            fonte_por_ano[ano] = "IBGE Estimativas (tabela 6579)"
            for k, v in nomes.items():
                municipios.setdefault(k, v)
        else:
            print(f"[IBGE] Estimativa {ano} ainda não disponível.")

    # 3) CSV manual (sobrescreve a API quando existir)
    if os.path.exists(IBGE_CSV_MANUAL):
        with open(IBGE_CSV_MANUAL, encoding="utf-8-sig") as f:
            amostra = f.read(4096)
            f.seek(0)
            delim = ";" if amostra.count(";") >= amostra.count(",") else ","
            n_manual = 0
            for row in _csv.DictReader(f, delimiter=delim):
                cod = re.sub(r"[^0-9]", "", str(row.get("municipio_codigo_ibge", "")))
                if not cod.startswith(str(UF_CODIGO_IBGE)):
                    continue  # município de outra UF
                ano = to_int_pop(row.get("ano"))
                pop = to_int_pop(row.get("populacao"))
                if not cod or not ano or not pop:
                    continue
                # aceita 6 dígitos: completa pelo código de 7 conhecido
                if len(cod) == 6:
                    cod = next((k for k in municipios if k[:6] == cod), None)
                    if not cod:
                        continue
                pop_por_ano.setdefault(ano, {})[cod] = pop
                nome_csv = (row.get("municipio_nome") or "").strip()
                if len(cod) == 7:
                    municipios.setdefault(cod, nome_csv or cod)
                fonte_por_ano[ano] = "CSV manual (ibge/populacao_municipios.csv)"
                n_manual += 1
        print(f"[IBGE] Registros do CSV manual: {n_manual}")

    # 4) Espelho automático dos arquivos oficiais do IBGE no GitHub
    #    (usado quando a API não respondeu; o IBGE costuma recusar conexões de
    #    servidores fora do Brasil, como os do Databricks).
    _faltando = [a for a in POPULATION_YEARS
                 if a not in pop_por_ano and a not in ANOS_SEM_ESTIMATIVA]
    if ANO_CENSO in POPULATION_YEARS and ANO_CENSO not in pop_por_ano:
        _faltando.append(ANO_CENSO)
    if _faltando or not municipios:
        _pops_esp, _nomes_esp, _fonte_esp = baixar_populacao_espelho(UF_CODIGO_IBGE)
        for _ano, _pops in _pops_esp.items():
            if _ano in _faltando and _pops:
                pop_por_ano[_ano] = _pops
                fonte_por_ano[_ano] = _fonte_esp
        for _c, _n in _nomes_esp.items():
            municipios.setdefault(_c, _n)
        if _pops_esp:
            print(f"[IBGE] Espelho automático usado para os anos: "
                  f"{sorted(a for a in _pops_esp if a in _faltando)}")

    print(
        "[IBGE] Anos obtidos diretamente: "
        f"{ {a: len(v) for a, v in sorted(pop_por_ano.items())} }"
    )


    # ==============================================================================
    # PREENCHER ANOS SEM DADO (interpolação geométrica / repetição)
    # ==============================================================================

    # Fallback: API de Localidades fora do ar -> usa códigos já conhecidos
    if not municipios and pop_por_ano:
        nomes_antigos = {}
        if spark.catalog.tableExists(POPULATION_TABLE):
            try:
                nomes_antigos = {
                    r["municipio_codigo_ibge"]: r["municipio_nome"]
                    for r in spark.table(POPULATION_TABLE)
                    .select("municipio_codigo_ibge", "municipio_nome").distinct().collect()
                    if r["municipio_codigo_ibge"]
                }
            except Exception:
                pass
        for a in pop_por_ano:
            for c in pop_por_ano[a]:
                if len(c) == 7:
                    municipios.setdefault(c, nomes_antigos.get(c) or c)
        print(f"[IBGE] Municípios reconstruídos a partir dos dados de população: {len(municipios)}")

    anos_com_dado = sorted(pop_por_ano)
    linhas_pop = []

    if anos_com_dado and municipios:
        for cod7, nome in sorted(municipios.items()):
            serie = {a: pop_por_ano[a][cod7] for a in anos_com_dado if cod7 in pop_por_ano[a]}
            anos_mun = sorted(serie)

            for ano in POPULATION_YEARS:
                if ano in serie:
                    pop, fonte = serie[ano], fonte_por_ano[ano]
                elif not anos_mun:
                    pop, fonte = None, "Sem dado IBGE"
                else:
                    antes = [a for a in anos_mun if a < ano]
                    depois = [a for a in anos_mun if a > ano]
                    if antes and depois:
                        a0, a1 = antes[-1], depois[0]
                        p0, p1 = serie[a0], serie[a1]
                        taxa = (p1 / p0) ** (1.0 / (a1 - a0))
                        pop = int(round(p0 * taxa ** (ano - a0)))
                        fonte = f"Interpolação geométrica {a0}-{a1}"
                    elif antes:
                        pop, fonte = serie[antes[-1]], f"Repetida de {antes[-1]}"
                    else:
                        pop, fonte = serie[depois[0]], f"Repetida de {depois[0]}"

                linhas_pop.append(
                    (cod7[:6], cod7, nome, UF_SIGLA, int(ano), pop, fonte)
                )


    schema_dim = (
        "municipio_codigo_6 string, municipio_codigo_ibge string, "
        "municipio_nome string, uf string, ano_populacao int, "
        "populacao bigint, fonte_populacao string"
    )

    tem_populacao = any(l[5] for l in linhas_pop)

    if tem_populacao:
        df_dim_municipio = spark.createDataFrame(linhas_pop, schema=schema_dim)
        (
            df_dim_municipio
            .write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(POPULATION_TABLE)
        )
        print(f"[IBGE] Dimensão salva em: {POPULATION_TABLE} ({len(linhas_pop):,} linhas)")

    elif spark.catalog.tableExists(POPULATION_TABLE):
        print(
            "[IBGE][WARN] Não foi possível obter população nesta execução. "
            f"Mantendo a versão anterior de {POPULATION_TABLE}."
        )
        if "fonte_populacao" not in spark.table(POPULATION_TABLE).columns:
            (
                spark.table(POPULATION_TABLE)
                .withColumn("fonte_populacao", F.lit("Versão anterior (fonte não registrada)"))
                .write.format("delta").mode("overwrite")
                .option("overwriteSchema", "true").saveAsTable(POPULATION_TABLE)
            )
            print("[IBGE] Coluna fonte_populacao adicionada à tabela anterior.")

    else:
        print(
            "[IBGE][WARN] Sem população disponível. Criando dimensão só com os "
            "municípios (incidência ficará nula). Use o CSV manual se a API falhar."
        )
        if municipios:
            linhas_vazias = [
                (c[:6], c, n, UF_SIGLA, int(a), None, "Sem dado IBGE")
                for c, n in municipios.items() for a in POPULATION_YEARS
            ]
            df_dim_municipio = spark.createDataFrame(linhas_vazias, schema=schema_dim)
        else:
            df_dim_municipio = (
                df_silver_persisted
                .select(F.col("ID_MN_RESI_CODIGO").alias("municipio_codigo_6"))
                .filter(F.col("municipio_codigo_6").isNotNull())
                .distinct()
                .crossJoin(
                    spark.createDataFrame([(int(a),) for a in POPULATION_YEARS], "ano_populacao int")
                )
                .select(
                    "municipio_codigo_6",
                    F.lit(None).cast("string").alias("municipio_codigo_ibge"),
                    F.lit(None).cast("string").alias("municipio_nome"),
                    F.lit(UF_SIGLA).alias("uf"),
                    "ano_populacao",
                    F.lit(None).cast("bigint").alias("populacao"),
                    F.lit("Sem dado IBGE").alias("fonte_populacao"),
                )
            )
        (
            df_dim_municipio
            .write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(POPULATION_TABLE)
        )


    # ==============================================================================
    # POPULAÇÃO DE MG POR SEXO (Censo 2022, tabela 9514) – denominador da
    # incidência por sexo usada nas tabelas gold_dengue_sexo_*.
    # Classificações: 2 = sexo (4 Homens, 5 Mulheres); 287 = idade (100362 Total);
    # 286 = forma de declaração da idade (113635 Total).
    # ==============================================================================

    mapa_sexo = {"4": "Masculino", "5": "Feminino"}
    linhas_sexo = []
    for _, _, cats, valor in ibge_v3(
        "9514", "93", ANO_CENSO, f"N3[{UF_CODIGO_IBGE}]",
        classificacao="2[4,5]|287[100362]|286[113635]"
    ):
        sexo = mapa_sexo.get(cats.get("2"))
        if sexo:
            linhas_sexo.append((sexo, int(valor), ANO_CENSO, "IBGE Censo 2022 (tabela 9514)"))

    if linhas_sexo:
        (
            spark.createDataFrame(
                linhas_sexo,
                "sexo_nome string, populacao bigint, ano_populacao int, fonte_populacao string"
            )
            .write.format("delta").mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(POPULATION_SEXO_TABLE)
        )
        print(f"[IBGE] População por sexo salva em: {POPULATION_SEXO_TABLE}")
    elif not spark.catalog.tableExists(POPULATION_SEXO_TABLE):
        print("[IBGE][WARN] População por sexo indisponível; incidência por sexo ficará nula.")


def _dimensao_ibge_em_cache():
    """Procura uma dimensão de população já gravada para a mesma UF que cubra
    todos os anos necessários: no próprio schema, no schema de produção (sem
    sufixo) ou no schema da dengue da mesma UF. Se achar fora do próprio schema,
    copia. Devolve o schema de origem, ou None."""
    candidatos = list(dict.fromkeys([SCHEMA, SCHEMA_BASE, f"dengue_{UF_SIGLA.lower()}"]))
    for sch in candidatos:
        t_pop = f"{CATALOG}.{sch}.dim_municipio_populacao"
        t_sexo = f"{CATALOG}.{sch}.dim_populacao_sexo_uf"
        if not spark.catalog.tableExists(t_pop):
            continue
        anos = {
            int(r[0]) for r in spark.table(t_pop).filter(F.col("populacao").isNotNull())
            .select("ano_populacao").distinct().collect()
        }
        if not anos:
            continue
        # anos que faltarem são completados depois (_completar_anos_populacao)
        if t_pop != POPULATION_TABLE:
            (spark.table(t_pop).write.format("delta").mode("overwrite")
             .option("overwriteSchema", "true").saveAsTable(POPULATION_TABLE))
            if spark.catalog.tableExists(t_sexo):
                (spark.table(t_sexo).write.format("delta").mode("overwrite")
                 .option("overwriteSchema", "true").saveAsTable(POPULATION_SEXO_TABLE))
        return sch
    return None


def _completar_anos_populacao():
    """Garante uma linha de população para TODOS os anos de POPULATION_YEARS.
    Ano sem dado (estimativa não publicada, API fora do ar, dimensão antiga com
    menos anos) recebe a população do ano mais próximo que existe, e isso fica
    escrito em fonte_populacao. Sem isso, a incidência desses anos ficaria nula
    e o canal endêmico perderia anos de histórico."""
    if not spark.catalog.tableExists(POPULATION_TABLE):
        return []
    dim = spark.table(POPULATION_TABLE)
    tem = sorted({
        int(r[0]) for r in dim.filter(F.col("populacao").isNotNull()).select("ano_populacao").distinct().collect()
    })
    faltam = [a for a in POPULATION_YEARS if a not in tem]
    if not tem or not faltam:
        return []
    mapa = [(int(a), int(min(tem, key=lambda x: (abs(x - a), -x)))) for a in faltam]
    novos = (
        dim.filter(F.col("populacao").isNotNull())
        .join(spark.createDataFrame(mapa, "_ano_novo int, _ano_origem int"),
              F.col("ano_populacao") == F.col("_ano_origem"))
        .withColumn("ano_populacao", F.col("_ano_novo"))
        .withColumn("fonte_populacao", F.concat(F.lit("Repetida de "), F.col("_ano_origem").cast("string"),
                                                F.lit(" (ano sem dado do IBGE)")))
        .drop("_ano_novo", "_ano_origem")
    )
    # A tabela é pequena (municípios x anos): traz para o driver e regrava, para
    # não sobrescrever uma tabela enquanto ela é lida.
    linhas = (
        dim.filter(~F.col("ano_populacao").isin(faltam))
        .unionByName(novos.select(*dim.columns))
        .collect()
    )
    (spark.createDataFrame(linhas, dim.schema)
     .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(POPULATION_TABLE))
    print(f"[IBGE] Anos sem população completados com o ano mais próximo: "
          f"{', '.join(f'{a}←{o}' for a, o in mapa)}")
    return mapa


_origem_cache_ibge = _dimensao_ibge_em_cache() if USAR_CACHE_IBGE else None
if _origem_cache_ibge:
    print(f"[IBGE] usar_cache_ibge = sim: dimensão reaproveitada de {CATALOG}.{_origem_cache_ibge} "
          "(API do IBGE não consultada).")
else:
    if USAR_CACHE_IBGE:
        print("[IBGE] Nenhuma dimensão de população gravada para esta UF; consultando a API.")
    _atualizar_dimensao_ibge()
_completar_anos_populacao()
if not spark.catalog.tableExists(POPULATION_SEXO_TABLE):
    print("[IBGE][WARN] Sem população por sexo (a API do IBGE não respondeu e não há cópia gravada): "
          "a incidência por sexo fica nula nesta execução. Rode de novo quando a API voltar.")

display(
    spark.table(POPULATION_TABLE)
    .groupBy("ano_populacao", "fonte_populacao")
    .agg(
        F.count("*").alias("municipios"),
        F.sum("populacao").alias("populacao_mg")
    )
    .orderBy("ano_populacao")
)

# COMMAND ----------

# DBTITLE 1,Registrar métrica da dimensão IBGE e iniciar cronômetro da Gold
registrar_metrica(
    RUN_ID, "ibge", time.perf_counter() - t_start_ibge,
    observacao=(f"cache de {_origem_cache_ibge}" if _origem_cache_ibge else "API do IBGE"),
)
t_start_gold = time.perf_counter()

# COMMAND ----------

# DBTITLE 1,26. BASE ANALÍTICA DA GOLD
# ==============================================================================
# 26. BASE ANALÍTICA DA GOLD
# ==============================================================================
# CORREÇÃO – semana epidemiológica:
# No SINAN, SEM_PRI vem no formato AAAASS (ex.: 202405). O código anterior
# usava esse valor inteiro como "semana", então a comparação histórica
# (partição por semana) nunca encontrava outros anos e o semanal ficava com
# semanas como 202405. Aqui separamos:
#   ano_epi     = AAAA   (ano epidemiológico oficial)
#   SEM_PRI_Int = SS     (1..53) – mesmo nome de antes, para não quebrar o dashboard
# Feito na Gold (a partir da Silver) para funcionar também com partições antigas.
#
# Casos prováveis (critério do Ministério da Saúde para incidência):
# todas as notificações, exceto descartadas (5) e chikungunya (13).
# ==============================================================================

sem_raw = F.col("SEM_PRI_Int").cast("int")

silver_gold = (
    df_silver_persisted
    .withColumn(
        "ano_epi",
        F.when(sem_raw >= 190001, F.floor(sem_raw / 100).cast("int"))
    )
    .withColumn(
        "SEM_PRI_Int",
        F.when(sem_raw >= 190001, (sem_raw % 100).cast("int"))
        .when(sem_raw.between(1, 53), sem_raw)
    )
    .withColumn(
        "ano_analise",
        F.coalesce(
            F.col("ano_epi"),
            F.year("DT_SIN_PRI_Parsed"),
            F.year("DT_NOTIFIC_Parsed"),
            F.col("_source_year").cast("int")
        )
    )
    .withColumn(
        "flag_caso_provavel",
        F.when(
            F.col("CLASSI_FIN_Int").isNull()
            | ~F.col("CLASSI_FIN_Int").isin(*CODIGOS_NAO_PROVAVEIS),
            1
        ).otherwise(0)
    )
)

# ------------------------------------------------------------------------------
# ÓBITOS – mesma regra do painel do Ministério da Saúde (versão 10)
#   obitos (flag_obito)       : evolução = óbito pelo agravo (EVOLUCAO 2) E caso
#                               CONFIRMADO (dengue: 10/11/12). É o "óbito
#                               confirmado" do painel e o numerador da letalidade.
#   obitos_evolucao_agravo    : EVOLUCAO 2 em qualquer classificação (regra das
#                               versões <= 9; inclui inconclusivos e casos ainda
#                               sem classificação). Fica como coluna de conferência.
#   obitos_investigacao       : EVOLUCAO 4, como antes.
# Feito aqui (Gold) e não na Silver: vale também no modo somente_gold, sem
# reprocessar a Silver.
# ------------------------------------------------------------------------------
silver_gold = (
    silver_gold
    .withColumn("flag_obito_evolucao_agravo", F.col("flag_obito"))
    .withColumn(
        "flag_obito",
        F.when((F.col("flag_obito_evolucao_agravo") == 1) & (F.col("flag_confirmado") == 1), 1).otherwise(0),
    )
)

if REMOVER_DUPLICADOS_SINAN:
    silver_gold = silver_gold.filter(F.col("flag_duplicado_sinan") == 0)
    print("[GOLD] Registros marcados como duplicados pelo SINAN (NDUPLIC_N=1) removidos.")

pop_dim = spark.table(POPULATION_TABLE).alias("pop")

gold_base = (
    silver_gold.alias("s")
    .join(
        pop_dim,
        (F.col("s.ID_MN_RESI_CODIGO") == F.col("pop.municipio_codigo_6"))
        & (F.col("s.ano_analise") == F.col("pop.ano_populacao")),
        "left"
    )
    .select(
        F.col("s.*"),
        F.col("pop.municipio_codigo_ibge"),
        F.col("pop.municipio_nome"),
        F.col("pop.uf").alias("uf_municipio"),
        F.col("pop.populacao").alias("populacao_ano"),
        F.col("pop.ano_populacao").alias("ano_populacao_referencia"),
        F.col("pop.fonte_populacao")
    )
)

# Fallback: população mais recente do município (para anos fora da dimensão)
latest_population = (
    spark.table(POPULATION_TABLE)
    .filter(F.col("populacao").isNotNull())
    .withColumn(
        "_rn",
        F.row_number().over(
            Window.partitionBy("municipio_codigo_6").orderBy(F.desc("ano_populacao"))
        )
    )
    .filter(F.col("_rn") == 1)
    .select(
        F.col("municipio_codigo_6").alias("_mun6"),
        F.col("municipio_codigo_ibge").alias("_cod7"),
        F.col("municipio_nome").alias("_nome"),
        F.col("populacao").alias("populacao_mais_recente"),
        F.col("ano_populacao").alias("ano_populacao_mais_recente")
    )
)

gold_base = (
    gold_base
    .join(latest_population, F.col("ID_MN_RESI_CODIGO") == F.col("_mun6"), "left")
    .withColumn("municipio_codigo_ibge", F.coalesce("municipio_codigo_ibge", "_cod7"))
    .withColumn("municipio_nome", F.coalesce("municipio_nome", "_nome"))
    .withColumn(
        "populacao_referencia",
        F.coalesce(F.col("populacao_ano"), F.col("populacao_mais_recente"))
    )
    .withColumn(
        "ano_populacao_referencia",
        F.coalesce(F.col("ano_populacao_referencia"), F.col("ano_populacao_mais_recente"))
    )
    .drop("_mun6", "_cod7", "_nome")
)

# ------------------------------------------------------------------------------
# PERÍODO DE ANÁLISE x HISTÓRICO DE REFERÊNCIA
#   gold_base_full : todos os anos carregados (START_YEAR..END_YEAR). Usada SÓ
#                    para o histórico do canal endêmico e dos limiares de alerta.
#   gold_base      : apenas ANO_INICIO_ANALISE..END_YEAR (2022-2026). Todas as
#                    tabelas descritivas e os resultados do artigo usam esta.
# ------------------------------------------------------------------------------
gold_base_full = gold_base
gold_base = gold_base.filter(F.col("ano_analise") >= ANO_INICIO_ANALISE)
print(
    f"[GOLD] Período de análise: {ANO_INICIO_ANALISE}-{END_YEAR}. "
    f"Anos anteriores servem apenas de histórico do canal endêmico."
)

# População total de MG por ano (soma dos municípios) – denominador estadual
pop_mg_ano = (
    spark.table(POPULATION_TABLE)
    .groupBy(F.col("ano_populacao").alias("_ano_pop"))
    .agg(F.sum("populacao").alias("populacao_mg"))
    .filter(F.col("populacao_mg") > 0)
)


def com_incidencia(df, col_ano, col_pop="populacao_mg"):
    """Junta a população de MG do ano e calcula incidência por 100 mil hab."""
    if col_pop == "populacao_mg":
        df = (
            df.join(pop_mg_ano, F.col(col_ano) == F.col("_ano_pop"), "left")
            .drop("_ano_pop")
        )
    for casos, nome in [
        ("casos_provaveis", "incidencia_provaveis_100mil"),
        ("casos_confirmados", "incidencia_confirmados_100mil"),
    ]:
        if casos in df.columns:
            df = df.withColumn(
                nome,
                F.when(
                    F.col(col_pop) > 0,
                    F.round(F.col(casos) / F.col(col_pop) * 100000, 2)
                )
            )
    return df

# COMMAND ----------

# DBTITLE 1,27. GOLD SEMANAL
# ==============================================================================
# 27. GOLD SEMANAL (ano e semana epidemiológicos) + incidência MG
# ==============================================================================

print(f"[GOLD] Criando {GOLD_PREFIX}_weekly...")

AGG_PADRAO = [
    F.sum("flag_notificado").alias("total_notificacoes"),
    F.sum("flag_caso_provavel").alias("casos_provaveis"),
    F.sum("flag_confirmado").alias("casos_confirmados"),
    F.sum("flag_dengue_classica").alias("dengue_classica"),
    F.sum("flag_sinais_alarme").alias("casos_sinais_alarme"),
    F.sum("flag_dengue_grave").alias("casos_graves"),
    F.sum("flag_hospitalizado").alias("hospitalizados"),
    F.sum("flag_obito").alias("obitos"),
    F.sum("flag_obito_evolucao_agravo").alias("obitos_evolucao_agravo"),
    F.sum("flag_obito_investigacao").alias("obitos_investigacao"),
    F.sum("flag_obito_outras_causas").alias("obitos_outras_causas"),
]

LETALIDADE = F.when(
    F.col("casos_confirmados") > 0,
    F.round(F.col("obitos") / F.col("casos_confirmados") * 100, 2)
).otherwise(F.lit(0.0))

df_gold_weekly = com_incidencia(
    gold_base
    .groupBy("ano_analise", "SEM_PRI_Int")
    .agg(*AGG_PADRAO)
    .withColumn("letalidade_pct", LETALIDADE),
    "ano_analise"
)

# COMMAND ----------

# DBTITLE 1,28. GOLD MENSAL
# ==============================================================================
# 28. GOLD MENSAL + incidência MG
# ==============================================================================

print(f"[GOLD] Criando {GOLD_PREFIX}_monthly...")

df_gold_monthly = com_incidencia(
    gold_base
    .groupBy("ano_notificacao", "mes_notificacao", "mes_nome")
    .agg(*AGG_PADRAO)
    .withColumn("letalidade_pct", LETALIDADE),
    "ano_notificacao"
)

# COMMAND ----------

# DBTITLE 1,29. GOLD ANUAL
# ==============================================================================
# 29. GOLD ANUAL + incidência MG
# ==============================================================================

print(f"[GOLD] Criando {GOLD_PREFIX}_annual...")

df_gold_annual = com_incidencia(
    gold_base
    .groupBy("ano_analise")
    .agg(
        *AGG_PADRAO,
        F.countDistinct(
            F.when(F.col("flag_confirmado") == 1, F.col("ID_MN_RESI_CODIGO"))
        ).alias("municipios_com_casos")
    )
    .withColumn("letalidade_pct", LETALIDADE),
    "ano_analise"
)

# Versão da fonte usada em cada ano (Last-Modified do arquivo no OpenDataSUS).
# O painel do Ministério muda toda semana: compare só números da mesma data.
_manif_anual = get_latest_manifest_by_year()
_versao_fonte = spark.createDataFrame(
    [(int(a), (m or {}).get("last_modified"), (m or {}).get("sha256"))
     for a, m in _manif_anual.items()],
    "_ano_fonte int, versao_fonte_last_modified string, versao_fonte_sha256 string",
) if _manif_anual else None
if _versao_fonte is not None:
    df_gold_annual = (
        df_gold_annual
        .join(_versao_fonte, F.col("ano_analise") == F.col("_ano_fonte"), "left")
        .drop("_ano_fonte")
    )

# COMMAND ----------

# DBTITLE 1,30. GOLD MUNICIPAL
# ==============================================================================
# 30. GOLD MUNICIPAL (todos os 853 municípios x ano, inclusive os sem casos)
# ==============================================================================
# Municípios sem notificação aparecem com 0 casos e incidência 0 – essencial
# para mapas coropléticos e para não superestimar médias municipais.

print(f"[GOLD] Criando {GOLD_PREFIX}_municipal...")

anos_analise = [
    r[0] for r in gold_base.select("ano_analise").distinct().collect()
    if r[0] is not None
]

casos_mun_ano = (
    gold_base
    .groupBy("ano_analise", "ID_MN_RESI_CODIGO")
    .agg(*AGG_PADRAO)
)

grade_mun_ano = (
    spark.table(POPULATION_TABLE)
    .filter(F.col("ano_populacao").isin(anos_analise))
    .select(
        F.col("ano_populacao").alias("_ano"),
        F.col("municipio_codigo_6").alias("_mun"),
        "municipio_codigo_ibge",
        "municipio_nome",
        "uf",
        F.col("populacao").alias("populacao_referencia"),
        F.col("ano_populacao").alias("ano_populacao_referencia"),
        "fonte_populacao"
    )
)

colunas_contagem = [
    "total_notificacoes", "casos_provaveis", "casos_confirmados",
    "dengue_classica", "casos_sinais_alarme", "casos_graves",
    "hospitalizados", "obitos", "obitos_investigacao", "obitos_outras_causas"
]

df_gold_municipal = (
    grade_mun_ano
    .join(
        casos_mun_ano,
        (F.col("_ano") == F.col("ano_analise"))
        & (F.col("_mun") == F.col("ID_MN_RESI_CODIGO")),
        "full_outer"
    )
    .withColumn("ano_analise", F.coalesce("ano_analise", "_ano"))
    .withColumn("ID_MN_RESI_CODIGO", F.coalesce("ID_MN_RESI_CODIGO", "_mun"))
    .withColumn("uf", F.coalesce(F.col("uf"), F.lit(UF_SIGLA)))
    .drop("_ano", "_mun")
    .fillna(0, subset=colunas_contagem)
    .withColumn("letalidade_pct", LETALIDADE)
)
df_gold_municipal = com_incidencia(
    df_gold_municipal, "ano_analise", col_pop="populacao_referencia"
)
# compatibilidade com o dashboard antigo
df_gold_municipal = df_gold_municipal.withColumn(
    "incidencia_100mil", F.col("incidencia_confirmados_100mil")
)

# COMMAND ----------

# DBTITLE 1,31. GOLD MUNICIPAL SEMANAL
# ==============================================================================
# 31. GOLD MUNICIPAL SEMANAL
# ==============================================================================

print(f"[GOLD] Criando {GOLD_PREFIX}_municipal_weekly...")

df_gold_municipal_weekly = com_incidencia(
    gold_base
    .groupBy(
        "ano_analise",
        "SEM_PRI_Int",
        "ID_MN_RESI_CODIGO",
        "municipio_codigo_ibge",
        "municipio_nome",
        "uf_municipio",
        "populacao_referencia",
        "ano_populacao_referencia"
    )
    .agg(*AGG_PADRAO),
    "ano_analise",
    col_pop="populacao_referencia"
).withColumn(
    "incidencia_100mil", F.col("incidencia_confirmados_100mil")
)

# COMMAND ----------

# DBTITLE 1,32. GOLD DEMOGRÁFICA
# ==============================================================================
# 32. GOLD DEMOGRÁFICA
# ==============================================================================

print(f"[GOLD] Criando {GOLD_PREFIX}_demographic...")

df_gold_demographic = (
    gold_base
    .groupBy(
        "ano_analise",
        "sexo_nome",
        "faixa_etaria"
    )
    .agg(
        F.sum("flag_notificado")
        .alias("total_notificacoes"),

        F.sum("flag_confirmado")
        .alias("casos_confirmados"),

        F.sum("flag_dengue_grave")
        .alias("casos_graves"),

        F.sum("flag_hospitalizado")
        .alias("hospitalizados"),

        F.sum("flag_obito")
        .alias("obitos")
    )
)

# COMMAND ----------

# DBTITLE 1,32.1 GOLD SEXO - RESUMO GERAL (série completa)
# ==============================================================================
# 32.1. GOLD SEXO - RESUMO GERAL
# ==============================================================================
# Reagrupa df_gold_demographic por sexo, somando todos os anos e faixas
# etárias. Inclui taxa de letalidade e taxa de hospitalização por sexo,
# indicadores usados no artigo.

print(f"[GOLD] Criando {GOLD_PREFIX}_sexo_summary...")

df_gold_sexo_summary = (
    df_gold_demographic
    .groupBy(
        "sexo_nome"
    )
    .agg(
        F.sum("total_notificacoes")
        .alias("total_notificacoes"),

        F.sum("casos_confirmados")
        .alias("casos_confirmados"),

        F.sum("casos_graves")
        .alias("casos_graves"),

        F.sum("hospitalizados")
        .alias("hospitalizados"),

        F.sum("obitos")
        .alias("obitos")
    )
    .withColumn(
        "taxa_letalidade_pct",
        F.round(
            F.col("obitos")
            /
            F.col("casos_confirmados")
            * 100,
            2
        )
    )
    .withColumn(
        "taxa_hospitalizacao_pct",
        F.round(
            F.col("hospitalizados")
            /
            F.col("casos_confirmados")
            * 100,
            2
        )
    )
    .withColumn(
        "taxa_gravidade_pct",
        F.round(
            F.col("casos_graves")
            /
            F.col("casos_confirmados")
            * 100,
            2
        )
    )
    .orderBy(
        F.desc("casos_confirmados")
    )
)

# COMMAND ----------

# DBTITLE 1,32.2 GOLD SEXO - EVOLUÇÃO ANUAL
# ==============================================================================
# 32.2. GOLD SEXO - EVOLUÇÃO ANUAL
# ==============================================================================
# Casos, hospitalizações e óbitos por sexo, ano a ano, para mostrar
# tendência temporal por sexo.

print(f"[GOLD] Criando {GOLD_PREFIX}_sexo_anual...")

df_gold_sexo_anual = (
    df_gold_demographic
    .groupBy(
        "ano_analise",
        "sexo_nome"
    )
    .agg(
        F.sum("total_notificacoes")
        .alias("total_notificacoes"),

        F.sum("casos_confirmados")
        .alias("casos_confirmados"),

        F.sum("casos_graves")
        .alias("casos_graves"),

        F.sum("hospitalizados")
        .alias("hospitalizados"),

        F.sum("obitos")
        .alias("obitos")
    )
    .withColumn(
        "taxa_letalidade_pct",
        F.round(
            F.col("obitos")
            /
            F.col("casos_confirmados")
            * 100,
            2
        )
    )
)

# Incidência por sexo – denominador: população de MG por sexo no Censo 2022
# (o IBGE não publica estimativas anuais por sexo para municípios/UF).
# ATENÇÃO (série ampliada): para anos anteriores a 2022 a incidência por sexo é
# APROXIMADA, pois usa a população do Censo 2022 como denominador fixo. Se essa
# tabela entrar no artigo, declare a aproximação ou restrinja-a a 2022 em diante.
if spark.catalog.tableExists(POPULATION_SEXO_TABLE):
    pop_sexo = spark.table(POPULATION_SEXO_TABLE).select(
        "sexo_nome", F.col("populacao").alias("populacao_sexo_censo2022")
    )
    df_gold_sexo_anual = (
        df_gold_sexo_anual
        .join(pop_sexo, "sexo_nome", "left")
        .withColumn(
            "incidencia_confirmados_100mil",
            F.round(F.col("casos_confirmados") / F.col("populacao_sexo_censo2022") * 100000, 2)
        )
    )

df_gold_sexo_anual = df_gold_sexo_anual.orderBy("ano_analise", "sexo_nome")

# COMMAND ----------

# DBTITLE 1,32.3 GOLD SEXO x FAIXA ETÁRIA
# ==============================================================================
# 32.3. GOLD SEXO x FAIXA ETÁRIA
# ==============================================================================
# Cruzamento sexo x faixa etária (somando todos os anos), útil para uma
# tabela ou heatmap.

print(f"[GOLD] Criando {GOLD_PREFIX}_sexo_faixa...")

df_gold_sexo_faixa = (
    df_gold_demographic
    .groupBy(
        "faixa_etaria",
        "sexo_nome"
    )
    .agg(
        F.sum("total_notificacoes")
        .alias("total_notificacoes"),

        F.sum("casos_confirmados")
        .alias("casos_confirmados"),

        F.sum("casos_graves")
        .alias("casos_graves"),

        F.sum("hospitalizados")
        .alias("hospitalizados"),

        F.sum("obitos")
        .alias("obitos")
    )
    .orderBy(
        "faixa_etaria",
        "sexo_nome"
    )
)

# COMMAND ----------

# DBTITLE 1,32.4 GOLD PERFIL CLÍNICO (sintomas) E FATORES DE RISCO
# ==============================================================================
# 32.4. PERFIL CLÍNICO E FATORES DE RISCO (casos confirmados)
# ==============================================================================
# (a) gold_dengue_sintomas: % de casos confirmados com cada sintoma, por ano e
#     faixa etária. Denominador = só quem teve o campo informado (1 ou 2).
# (b) gold_dengue_fatores_risco: para cada comorbidade (e gestação), compara o
#     risco de internação, de forma grave (sinais de alarme ou dengue grave) e
#     de óbito entre expostos e não expostos: risco relativo com IC 95%.
#     É uma associação BRUTA (sem ajuste por idade ou outros fatores) e depende
#     de os campos terem sido preenchidos; declarar isso no artigo.
# ==============================================================================

import math

print("[GOLD] Criando perfil clínico e fatores de risco...")

confirmados_clin = (
    gold_base
    .filter(F.col("flag_confirmado") == 1)
    .withColumn(
        "flag_forma_grave",
        F.when((F.col("flag_sinais_alarme") == 1) | (F.col("flag_dengue_grave") == 1), 1).otherwise(0)
    )
)

# ---- (a) sintomas ---------------------------------------------------------------
sintomas_presentes = [n for n in SINTOMAS if f"sint_{n}" in confirmados_clin.columns]

if sintomas_presentes:
    sint_array = F.array(*[
        F.struct(F.lit(n).alias("sintoma"), F.col(f"sint_{n}").alias("valor"))
        for n in sintomas_presentes
    ])
    sint_long = (
        confirmados_clin
        .withColumn("_s", F.explode(sint_array))
        .select("ano_analise", "faixa_etaria", F.col("_s.sintoma").alias("sintoma"), F.col("_s.valor").alias("valor"))
    )

    def _agg_sintomas(df, chaves, faixa_rotulo=None):
        r = df.groupBy(*chaves).agg(
            F.count("valor").alias("n_informado"),
            F.sum("valor").alias("n_presente"),
        )
        if faixa_rotulo is not None:
            r = r.withColumn("faixa_etaria", F.lit(faixa_rotulo))
        return r.select("ano_analise", "faixa_etaria", "sintoma", "n_informado", "n_presente")

    df_gold_sintomas = (
        _agg_sintomas(sint_long, ["ano_analise", "faixa_etaria", "sintoma"])
        .unionByName(_agg_sintomas(sint_long, ["ano_analise", "sintoma"], "Todas"))
        .withColumn(
            "pct_presente",
            F.when(F.col("n_informado") > 0, F.round(F.col("n_presente") / F.col("n_informado") * 100, 2))
        )
        .orderBy("ano_analise", "sintoma", "faixa_etaria")
    )
else:
    print(f"[GOLD][WARN] Nenhuma coluna de sintoma encontrada; {GOLD_SINTOMAS} ficará vazia.")
    df_gold_sintomas = spark.createDataFrame(
        [], "ano_analise int, faixa_etaria string, sintoma string, n_informado long, n_presente long, pct_presente double"
    )

# ---- (b) fatores de risco -------------------------------------------------------
fatores_presentes = [(n, f"comorb_{n}") for n in list(COMORBIDADES) + ["gestante"]
                     if f"comorb_{n}" in confirmados_clin.columns]
DESFECHOS = [
    ("internacao", "flag_hospitalizado"),
    ("forma_grave", "flag_forma_grave"),
    ("obito", "flag_obito"),
]

schema_risco = (
    "ano string, fator string, desfecho string, n_expostos long, eventos_expostos long, "
    "taxa_expostos_pct double, n_nao_expostos long, eventos_nao_expostos long, "
    "taxa_nao_expostos_pct double, risco_relativo double, ic95_inferior double, ic95_superior double"
)

linhas_risco = []
if fatores_presentes:
    aggs_r = []
    for fator, col_f in fatores_presentes:
        exp = F.col(col_f) == 1
        nexp = F.col(col_f) == 0
        for desf, col_d in DESFECHOS:
            ev = F.col(col_d) == 1
            k = f"{fator}__{desf}"
            aggs_r += [
                F.sum(exp.cast("int")).alias(f"{k}__n1"),
                F.sum((exp & ev).cast("int")).alias(f"{k}__a"),
                F.sum(nexp.cast("int")).alias(f"{k}__n0"),
                F.sum((nexp & ev).cast("int")).alias(f"{k}__c"),
            ]

    resultado_risco = (
        confirmados_clin
        .rollup("ano_analise")  # uma linha por ano + uma linha total (ano nulo)
        .agg(*aggs_r)
        .collect()
    )

    for row in resultado_risco:
        ano_rot = "Todos" if row["ano_analise"] is None else str(int(row["ano_analise"]))
        for fator, _ in fatores_presentes:
            for desf, _ in DESFECHOS:
                k = f"{fator}__{desf}"
                n1, a, n0, c = (int(row[f"{k}__{x}"] or 0) for x in ("n1", "a", "n0", "c"))
                t1 = a / n1 * 100 if n1 else None
                t0 = c / n0 * 100 if n0 else None
                rr = lo = hi = None
                if n1 and n0 and a > 0 and c > 0:
                    rr = (a / n1) / (c / n0)
                    se = math.sqrt(1 / a - 1 / n1 + 1 / c - 1 / n0)
                    lo, hi = rr * math.exp(-1.96 * se), rr * math.exp(1.96 * se)
                linhas_risco.append((
                    ano_rot, fator, desf, n1, a,
                    round(t1, 2) if t1 is not None else None,
                    n0, c,
                    round(t0, 2) if t0 is not None else None,
                    round(rr, 3) if rr is not None else None,
                    round(lo, 3) if lo is not None else None,
                    round(hi, 3) if hi is not None else None,
                ))

df_gold_fatores_risco = spark.createDataFrame(linhas_risco, schema_risco)

# COMMAND ----------

# DBTITLE 1,32.5 GOLD DECODIFICAÇÃO COMPLETA (perfil, laboratório, local de infecção, tempos, gravidade, cubo)
# ==============================================================================
# 32.5 GOLD – O QUE A FICHA DE NOTIFICAÇÃO PERMITE DESCREVER
# ==============================================================================
# Seis tabelas novas, todas por ano (período de análise):
#   gold_dengue_perfil            sexo x faixa etária x raça x escolaridade x
#                                 classificação x critério x evolução x internação
#   gold_dengue_laboratorio       sorotipo e resultado de IgM, NS1, RT-PCR, isolamento
#   gold_dengue_autoctonia        local provável de infecção por município de residência
#   gold_dengue_tempos            mediana e P90 dos tempos entre eventos
#   gold_dengue_gravidade_sinais  prevalência dos sinais de gravidade e hemorragia
#   gold_dengue_cubo_semanal      semana x município x sexo x classificação
#   gold_dengue_demografico_semanal  ano x semana x sexo x faixa etária x raça/cor
#   gold_dengue_clinico_semanal   ano x semana x sintoma/comorbidade/sinal de alarme
#   gold_dengue_hospitalizacao_semanal ano x semana x internação x sexo x faixa x classificação
#   gold_dengue_regional          ano x regional de saúde de residência
#   (casos por município, ano e semana: gold_dengue_municipal_weekly)
# ==============================================================================

if "lab_igm" not in gold_base.columns:
    raise RuntimeError(
        "A Silver atual não tem os campos decodificados da versão 9 (laboratório, "
        "sorotipo, local de infecção). Rode uma vez no modo 'completo' para recriar a "
        "Silver; depois o modo 'somente_gold' volta a funcionar."
    )

print("[GOLD] Criando tabelas de decodificação completa...")

_n_not = F.sum("flag_notificado").alias("notificacoes")
_n_prov = F.sum("flag_caso_provavel").alias("casos_provaveis")
_n_obito = F.sum("flag_obito").alias("obitos")
_n_obito_inv = F.sum("flag_obito_investigacao").alias("obitos_investigacao")
_n_hosp = F.sum("flag_hospitalizado").alias("hospitalizados")

# 1) Perfil sociodemográfico e clínico
df_gold_perfil = (
    gold_base
    .groupBy(
        "ano_analise", "sexo_nome", "faixa_etaria", "raca_nome",
        "escolaridade_nome", "classificacao_nome", "criterio_nome",
        "evolucao_nome", "hospitalizado_nome"
    )
    .agg(_n_not, _n_prov, _n_obito, _n_hosp)
)

# 2) Laboratório e sorotipo
df_gold_laboratorio = (
    gold_base
    .groupBy(
        "ano_analise", "sorotipo", "lab_igm", "lab_ns1", "lab_rtpcr",
        "lab_isolamento_viral", "criterio_nome"
    )
    .agg(_n_not, _n_prov, _n_obito)
)

# 3) Local provável de infecção
df_gold_autoctonia = (
    gold_base
    .withColumn(
        "infeccao_no_municipio_residencia",
        F.when(F.col("municipio_infeccao_codigo").isNull() | (F.col("municipio_infeccao_codigo") == ""), "Não informado")
        .when(F.col("municipio_infeccao_codigo") == F.col("ID_MN_RESI_CODIGO"), "Sim")
        .otherwise("Não")
    )
    .groupBy(
        "ano_analise", F.col("ID_MN_RESI_CODIGO").alias("municipio_codigo"),
        "municipio_nome", "autoctone_nome", "infeccao_no_municipio_residencia"
    )
    .agg(_n_not, _n_prov)
)

# 4) Tempos entre eventos (mediana e P90 por ano e classificação)
_colunas_tempo = [
    ("dias_sintoma_notificacao", "Início dos sintomas até a notificação"),
    ("dias_sintoma_internacao", "Início dos sintomas até a internação"),
    ("dias_sintoma_alarme", "Início dos sintomas até os sinais de alarme"),
    ("dias_sintoma_gravidade", "Início dos sintomas até a gravidade"),
    ("dias_sintoma_obito", "Início dos sintomas até o óbito"),
    ("dias_notificacao_encerramento", "Notificação até o encerramento do caso"),
]
_partes_tempo = []
for _c, _rot in _colunas_tempo:
    _partes_tempo.append(
        gold_base
        .filter(F.col("flag_caso_provavel") == 1)
        .groupBy("ano_analise", "classificacao_nome")
        .agg(
            F.count(F.col(_c)).alias("n_com_data"),
            F.expr(f"percentile_approx({_c}, 0.5)").alias("mediana_dias"),
            F.expr(f"percentile_approx({_c}, 0.9)").alias("p90_dias"),
        )
        .withColumn("intervalo", F.lit(_rot))
        .select("ano_analise", "classificacao_nome", "intervalo", "n_com_data", "mediana_dias", "p90_dias")
    )
df_gold_tempos = _partes_tempo[0]
for _d in _partes_tempo[1:]:
    df_gold_tempos = df_gold_tempos.unionByName(_d)

# 5) Prevalência dos sinais de gravidade e das manifestações hemorrágicas
_sinais = (
    [(c, "Sinal de gravidade", c[len("grav_"):]) for c in gold_base.columns if c.startswith("grav_")]
    + [(c, "Manifestação hemorrágica", c[len("hemor_"):]) for c in gold_base.columns if c.startswith("hemor_")]
)
if _sinais:
    _pares = ", ".join(f"'{c}|{g}|{n}', `{c}`" for c, g, n in _sinais)
    df_gold_gravidade_sinais = (
        gold_base
        .filter(F.col("flag_caso_provavel") == 1)
        .select("ano_analise", F.expr(f"stack({len(_sinais)}, {_pares}) as (chave, valor)"))
        .withColumn("grupo", F.split("chave", r"\|").getItem(1))
        .withColumn("sinal", F.split("chave", r"\|").getItem(2))
        .groupBy("ano_analise", "grupo", "sinal")
        .agg(
            F.count("valor").alias("n_informado"),
            F.sum("valor").alias("n_presente"),
        )
        .withColumn(
            "pct_presente",
            F.when(F.col("n_informado") > 0, F.round(F.col("n_presente") / F.col("n_informado") * 100, 2))
        )
    )
else:
    df_gold_gravidade_sinais = spark.createDataFrame(
        [], "ano_analise int, grupo string, sinal string, n_informado long, n_presente long, pct_presente double"
    )

# 6) Cubo semanal: semana x município x sexo x classificação
df_gold_cubo_semanal = (
    gold_base
    .groupBy(
        "ano_analise", F.col("SEM_PRI_Int").alias("semana"),
        F.col("ID_MN_RESI_CODIGO").alias("municipio_codigo"),
        "sexo_nome", "classificacao_nome"
    )
    .agg(_n_not, _n_prov, _n_obito, _n_obito_inv, _n_hosp)
)

# 7) Regional de saúde de residência (código; o nome vem de tabela de referência da SES-MG)
df_gold_regional = (
    gold_base
    .groupBy("ano_analise", "regional_saude_residencia")
    .agg(
        F.countDistinct("ID_MN_RESI_CODIGO").alias("municipios_com_casos"),
        _n_not, _n_prov, _n_obito, _n_obito_inv, _n_hosp,
    )
)

# 8) Sexo x faixa etária x raça/cor, por ano e semana epidemiológica
df_gold_demografico_semanal = (
    gold_base
    .groupBy(
        "ano_analise", F.col("SEM_PRI_Int").alias("semana"),
        "sexo_nome", "faixa_etaria", "raca_nome"
    )
    .agg(_n_not, _n_prov, _n_obito, _n_obito_inv, _n_hosp)
)

# 9) Sintomas, comorbidades e sinais de alarme por ano e semana epidemiológica.
#    Base = casos prováveis; denominador = quem teve o campo informado.
_itens_clin = (
    [(c, "Sintoma", c[len("sint_"):]) for c in gold_base.columns if c.startswith("sint_")]
    + [(c, "Comorbidade", c[len("comorb_"):]) for c in gold_base.columns if c.startswith("comorb_")]
    + [(c, "Sinal de alarme", c[len("alarme_"):]) for c in gold_base.columns if c.startswith("alarme_")]
)
if _itens_clin:
    _pares_clin = ", ".join(f"'{g}|{n}', `{c}`" for c, g, n in _itens_clin)
    df_gold_clinico_semanal = (
        gold_base
        .filter(F.col("flag_caso_provavel") == 1)
        .select(
            "ano_analise", F.col("SEM_PRI_Int").alias("semana"),
            F.expr(f"stack({len(_itens_clin)}, {_pares_clin}) as (chave, valor)")
        )
        .withColumn("grupo", F.split("chave", r"\|").getItem(0))
        .withColumn("item", F.split("chave", r"\|").getItem(1))
        .groupBy("ano_analise", "semana", "grupo", "item")
        .agg(
            F.count("valor").alias("n_informado"),
            F.sum("valor").alias("n_presente"),
        )
        .withColumn(
            "pct_presente",
            F.when(F.col("n_informado") > 0, F.round(F.col("n_presente") / F.col("n_informado") * 100, 2))
        )
    )
else:
    df_gold_clinico_semanal = spark.createDataFrame(
        [], "ano_analise int, semana int, grupo string, item string, n_informado long, n_presente long, pct_presente double"
    )

# 10) Hospitalização por ano e semana epidemiológica
df_gold_hospitalizacao_semanal = (
    gold_base
    .groupBy(
        "ano_analise", F.col("SEM_PRI_Int").alias("semana"),
        "hospitalizado_nome", "sexo_nome", "faixa_etaria", "classificacao_nome"
    )
    .agg(_n_not, _n_prov, _n_obito)
)

print("[GOLD] Tabelas de decodificação completa criadas.")

# COMMAND ----------

# DBTITLE 1,32.6 GOLD COEFICIENTE DE INCIDÊNCIA
# ==============================================================================
# 32.6 COEFICIENTE DE INCIDÊNCIA (casos prováveis por 100 mil habitantes)
# ==============================================================================
#   coeficiente = casos prováveis no período / população do mesmo local e ano x 100.000
#
# Uma única tabela longa (gold_dengue_incidencia), um nível por vez:
#   UF_ANO, UF_SEMANA, UF_ACUMULADA (soma do ano até a semana),
#   MUNICIPIO_ANO, MUNICIPIO_SEMANA, SEXO_ANO (Censo 2022) e, se existir o arquivo
#   ibge/populacao_faixa_etaria.csv, FAIXA_ETARIA_ANO.
# Cada linha traz a população usada e o intervalo de confiança de 95% (aproximação
# de Byar para contagens de Poisson), para o artigo mostrar a incerteza em
# municípios pequenos, onde poucos casos mudam muito o coeficiente.
# Coeficiente SEMANAL é o da semana, sem anualizar.
# ==============================================================================

print("[GOLD] Calculando coeficientes de incidência...")

_Z = 1.96


def _com_ic(df):
    """Acrescenta coeficiente e IC 95% (Byar) a um df com casos_provaveis e populacao."""
    c = F.col("casos_provaveis").cast("double")
    pop = F.col("populacao").cast("double")
    inf = F.when(c > 0, c * F.pow(1 - 1 / (9 * c) - _Z / (3 * F.sqrt(c)), F.lit(3.0))).otherwise(F.lit(0.0))
    sup = (c + 1) * F.pow(1 - 1 / (9 * (c + 1)) + _Z / (3 * F.sqrt(c + 1)), F.lit(3.0))
    return (
        df
        .withColumn("coef_incidencia_100mil", F.when(pop > 0, F.round(c / pop * 100000, 2)))
        .withColumn("ic95_inf", F.when(pop > 0, F.round(inf / pop * 100000, 2)))
        .withColumn("ic95_sup", F.when(pop > 0, F.round(sup / pop * 100000, 2)))
    )


_COLS_INC = [
    "nivel", "ano_analise", "semana", "codigo", "nome", "casos_provaveis",
    "populacao", "coef_incidencia_100mil", "ic95_inf", "ic95_sup", "base_populacao",
]
_pop_uf = pop_mg_ano.select(F.col("_ano_pop").alias("ano_analise"), F.col("populacao_mg").alias("populacao"))

# --- UF por ano, por semana e acumulada -------------------------------------
_uf_sem = (
    gold_base.groupBy("ano_analise", F.col("SEM_PRI_Int").alias("semana"))
    .agg(F.sum("flag_caso_provavel").alias("casos_provaveis"))
    .filter(F.col("semana").isNotNull())
)
_jan = Window.partitionBy("ano_analise").orderBy("semana").rowsBetween(Window.unboundedPreceding, Window.currentRow)

_uf_semana = _com_ic(
    _uf_sem.join(_pop_uf, "ano_analise", "left")
    .withColumn("nivel", F.lit("UF_SEMANA")).withColumn("codigo", F.lit(str(UF_CODIGO_IBGE))).withColumn("nome", F.lit(UF_NOME))
    .withColumn("base_populacao", F.lit("Estimativa/Censo IBGE do ano"))
)
_uf_acum = _com_ic(
    _uf_sem.withColumn("casos_provaveis", F.sum("casos_provaveis").over(_jan))
    .join(_pop_uf, "ano_analise", "left")
    .withColumn("nivel", F.lit("UF_ACUMULADA")).withColumn("codigo", F.lit(str(UF_CODIGO_IBGE))).withColumn("nome", F.lit(UF_NOME))
    .withColumn("base_populacao", F.lit("Estimativa/Censo IBGE do ano"))
)
_uf_ano = _com_ic(
    _uf_sem.groupBy("ano_analise").agg(F.sum("casos_provaveis").alias("casos_provaveis"))
    .join(_pop_uf, "ano_analise", "left")
    .withColumn("nivel", F.lit("UF_ANO")).withColumn("semana", F.lit(None).cast("int"))
    .withColumn("codigo", F.lit(str(UF_CODIGO_IBGE))).withColumn("nome", F.lit(UF_NOME))
    .withColumn("base_populacao", F.lit("Estimativa/Censo IBGE do ano"))
)

# --- Município por ano e por semana -----------------------------------------
_mun_base = ["ano_analise", "ID_MN_RESI_CODIGO", "municipio_nome", "populacao_referencia", "fonte_populacao"]
_mun_ano = _com_ic(
    gold_base.groupBy(*_mun_base)
    .agg(F.sum("flag_caso_provavel").alias("casos_provaveis"))
    .withColumn("nivel", F.lit("MUNICIPIO_ANO")).withColumn("semana", F.lit(None).cast("int"))
    .withColumn("codigo", F.col("ID_MN_RESI_CODIGO")).withColumn("nome", F.col("municipio_nome"))
    .withColumn("populacao", F.col("populacao_referencia")).withColumn("base_populacao", F.col("fonte_populacao"))
)
_mun_sem = _com_ic(
    gold_base.filter(F.col("SEM_PRI_Int").isNotNull())
    .groupBy(*_mun_base, F.col("SEM_PRI_Int").alias("semana"))
    .agg(F.sum("flag_caso_provavel").alias("casos_provaveis"))
    .withColumn("nivel", F.lit("MUNICIPIO_SEMANA"))
    .withColumn("codigo", F.col("ID_MN_RESI_CODIGO")).withColumn("nome", F.col("municipio_nome"))
    .withColumn("populacao", F.col("populacao_referencia")).withColumn("base_populacao", F.col("fonte_populacao"))
)

_partes_inc = [
    d.select(*_COLS_INC) for d in (_uf_ano, _uf_semana, _uf_acum, _mun_ano, _mun_sem)
]

# --- Sexo por ano (Censo 2022) -----------------------------------------------
if spark.catalog.tableExists(POPULATION_SEXO_TABLE):
    _pop_sexo = spark.table(POPULATION_SEXO_TABLE).select("sexo_nome", F.col("populacao").cast("long").alias("populacao"))
    _sexo_ano = _com_ic(
        gold_base.filter(F.col("sexo_nome").isin("Masculino", "Feminino"))
        .groupBy("ano_analise", "sexo_nome").agg(F.sum("flag_caso_provavel").alias("casos_provaveis"))
        .join(_pop_sexo, "sexo_nome", "left")
        .withColumn("nivel", F.lit("SEXO_ANO")).withColumn("semana", F.lit(None).cast("int"))
        .withColumn("codigo", F.col("sexo_nome")).withColumn("nome", F.col("sexo_nome"))
        .withColumn("base_populacao", F.lit("Censo 2022 (fixa; aproximada em outros anos)"))
    )
    _partes_inc.append(_sexo_ano.select(*_COLS_INC))
else:
    print("[INCIDÊNCIA][WARN] Sem população por sexo (tabela dim_populacao_sexo_uf); nível SEXO_ANO não calculado.")

# --- Faixa etária por ano (arquivo opcional) -----------------------------------
# Arquivo: <Volume>/ibge/populacao_faixa_etaria.csv, colunas  ano;faixa_etaria;populacao
# Rótulos exatamente: 00-04 anos, 05-09 anos, 10-19 anos, 20-29 anos, 30-39 anos,
# 40-49 anos, 50-59 anos, 60-69 anos, 70-79 anos, 80 anos ou mais.
# Deixe "ano" vazio para usar a mesma população em todos os anos (ex.: Censo 2022).
_arq_faixa = os.path.join(VOLUME_PATH, "ibge", "populacao_faixa_etaria.csv")
if os.path.exists(_arq_faixa):
    _linhas_faixa = []
    with open(_arq_faixa, encoding="utf-8-sig") as _f:
        _amostra = _f.read(2048); _f.seek(0)
        _delim = ";" if _amostra.count(";") >= _amostra.count(",") else ","
        for _r in _csv.DictReader(_f, delimiter=_delim):
            _pop_f = to_int_pop(_r.get("populacao"))
            _faixa = (_r.get("faixa_etaria") or "").strip()
            if _pop_f and _faixa:
                _ano_f = to_int_pop(_r.get("ano"))
                _linhas_faixa.append((_ano_f, _faixa, int(_pop_f)))
    if _linhas_faixa:
        _pop_faixa = spark.createDataFrame(_linhas_faixa, "ano_pop int, faixa_pop string, populacao bigint")
        _faixa_ano = (
            gold_base
            .withColumn(
                "faixa_inc",
                F.when(F.col("faixa_etaria").isin("Menor de 1 ano", "01-04 anos"), "00-04 anos")
                .otherwise(F.col("faixa_etaria"))
            )
            .filter(F.col("faixa_inc") != "Ignorada")
            .groupBy("ano_analise", "faixa_inc").agg(F.sum("flag_caso_provavel").alias("casos_provaveis"))
            .join(
                _pop_faixa,
                (F.col("faixa_inc") == _pop_faixa["faixa_pop"])
                & (_pop_faixa["ano_pop"].isNull() | (_pop_faixa["ano_pop"] == F.col("ano_analise"))),
                "left"
            )
            .select("ano_analise", F.col("faixa_inc"), "casos_provaveis", "populacao")
        )
        _faixa_ano = _com_ic(
            _faixa_ano
            .withColumn("nivel", F.lit("FAIXA_ETARIA_ANO")).withColumn("semana", F.lit(None).cast("int"))
            .withColumn("codigo", F.col("faixa_inc")).withColumn("nome", F.col("faixa_inc"))
            .withColumn("base_populacao", F.lit("CSV manual (ibge/populacao_faixa_etaria.csv)"))
        )
        _partes_inc.append(_faixa_ano.select(*_COLS_INC))
        print(f"[INCIDÊNCIA] Faixa etária calculada com {len(_linhas_faixa)} linhas de população.")
else:
    print(
        "[INCIDÊNCIA] Sem ibge/populacao_faixa_etaria.csv: incidência por faixa etária não calculada "
        "(precisa da população por faixa; ver comentário desta seção)."
    )

df_gold_incidencia = _partes_inc[0]
for _d in _partes_inc[1:]:
    df_gold_incidencia = df_gold_incidencia.unionByName(_d)

print("[GOLD] Coeficientes de incidência prontos.")

# COMMAND ----------

# DBTITLE 1,33. GOLD GRAVIDADE
# ==============================================================================
# 33. GOLD GRAVIDADE
# ==============================================================================

print(f"[GOLD] Criando {GOLD_PREFIX}_severity...")

df_gold_severity = (
    gold_base
    .groupBy(
        "ano_analise",
        "classificacao_nome"
    )
    .agg(
        F.count("*")
        .alias("total_registros"),

        F.sum("flag_confirmado")
        .alias("casos_confirmados"),

        F.sum("flag_dengue_grave")
        .alias("casos_graves"),

        F.sum("flag_hospitalizado")
        .alias("hospitalizados"),

        F.sum("flag_obito")
        .alias("obitos")
    )
)

# COMMAND ----------

# DBTITLE 1,34. GOLD HOSPITALIZAÇÃO
# ==============================================================================
# 34. GOLD HOSPITALIZAÇÃO
# ==============================================================================

print(f"[GOLD] Criando {GOLD_PREFIX}_hospitalization...")

df_gold_hospitalization = (
    gold_base
    .groupBy(
        "ano_analise"
    )
    .agg(
        F.sum("flag_confirmado")
        .alias("casos_confirmados"),

        F.sum("flag_hospitalizado")
        .alias("hospitalizados"),

        F.sum("flag_dengue_grave")
        .alias("casos_graves"),

        F.sum("flag_obito")
        .alias("obitos")
    )
    .withColumn(
        "percentual_hospitalizacao",
        F.when(
            F.col("casos_confirmados") > 0,
            F.round(
                F.col("hospitalizados")
                / F.col("casos_confirmados")
                * 100,
                2
            )
        ).otherwise(F.lit(0.0))
    )
)

# COMMAND ----------

# DBTITLE 1,35. GOLD COMPARAÇÃO HISTÓRICA
# ==============================================================================
# 35. GOLD COMPARAÇÃO HISTÓRICA
#
# Importante:
# a média histórica de uma semana NÃO inclui a própria observação ao calcular
# a média de referência daquela observação.
# ==============================================================================

weekly_base = (
    gold_base
    .groupBy(
        "ano_analise",
        "SEM_PRI_Int"
    )
    .agg(
        F.sum("flag_confirmado")
        .alias("casos_confirmados"),

        F.sum("flag_obito")
        .alias("obitos")
    )
)

window_week = Window.partitionBy(
    "SEM_PRI_Int"
)

df_gold_comparison = (
    weekly_base
    .withColumn(
        "media_historica",
        F.avg("casos_confirmados")
        .over(window_week)
    )
    .withColumn(
        "maximo_historico",
        F.max("casos_confirmados")
        .over(window_week)
    )
    .withColumn(
        "minimo_historico",
        F.min("casos_confirmados")
        .over(window_week)
    )
    .withColumn(
        "media_sem_a_observacao",
        F.when(
            F.count("*").over(window_week) > 1,
            (
                F.sum("casos_confirmados")
                .over(window_week)
                -
                F.col("casos_confirmados")
            )
            /
            (
                F.count("*").over(window_week) - 1
            )
        )
    )
    .withColumn(
        "desvio_vs_media_pct",
        F.when(
            F.col("media_sem_a_observacao") > 0,
            F.round(
                (
                    F.col("casos_confirmados")
                    -
                    F.col("media_sem_a_observacao")
                )
                /
                F.col("media_sem_a_observacao")
                * 100,
                2
            )
        )
    )
    .withColumn(
        "situacao_semana",
        F.when(
            F.col("media_sem_a_observacao").isNull(),
            "Sem histórico suficiente"
        )
        .when(
            F.col("casos_confirmados")
            >
            F.col("media_sem_a_observacao") * 1.20,
            "Acima da média"
        )
        .when(
            F.col("casos_confirmados")
            <
            F.col("media_sem_a_observacao") * 0.80,
            "Abaixo da média"
        )
        .otherwise(
            "Próxima da média"
        )
    )
)

# COMMAND ----------

# DBTITLE 1,36. GOLD ALERTAS MUNICIPAIS
# ==============================================================================
# 36. GOLD ALERTAS MUNICIPAIS
#
# Regra operacional para o dashboard:
# ALTO  = >= 50 casos na semana e aumento >= 50%
# MÉDIO = >= 20 casos na semana e aumento >= 25%
#
# Essas regras são regras analíticas do projeto, NÃO uma classificação oficial
# do Ministério da Saúde.
# ==============================================================================

municipal_week_base = df_gold_municipal_weekly

window_municipio = Window.partitionBy(
    "ID_MN_RESI_CODIGO"
).orderBy(
    "ano_analise",
    "SEM_PRI_Int"
)

df_gold_alertas = (
    municipal_week_base
    .withColumn(
        "casos_semana_anterior",
        F.lag("casos_confirmados")
        .over(window_municipio)
    )
    .withColumn(
        "variacao_percentual",
        F.when(
            F.col("casos_semana_anterior") > 0,
            F.round(
                (
                    F.col("casos_confirmados")
                    -
                    F.col("casos_semana_anterior")
                )
                /
                F.col("casos_semana_anterior")
                * 100,
                2
            )
        )
    )
    .withColumn(
        "nivel_alerta",
        F.when(
            (
                (F.col("casos_confirmados") >= 50)
                &
                (F.col("variacao_percentual") >= 50)
            ),
            "ALTO"
        )
        .when(
            (
                (F.col("casos_confirmados") >= 20)
                &
                (F.col("variacao_percentual") >= 25)
            ),
            "MEDIO"
        )
        .otherwise("NORMAL")
    )
    .filter(
        F.col("nivel_alerta") != "NORMAL"
    )
)

# COMMAND ----------

# DBTITLE 1,37. GOLD INDICADORES GERAIS
# ==============================================================================
# 37. GOLD INDICADORES GERAIS
# ==============================================================================

print(f"[GOLD] Criando {GOLD_PREFIX}_indicators...")

df_gold_indicators = (
    gold_base
    .agg(
        F.sum("flag_notificado")
        .alias("total_notificacoes"),

        F.sum("flag_caso_provavel")
        .alias("total_casos_provaveis"),

        F.sum("flag_confirmado")
        .alias("total_casos_confirmados"),

        F.sum("flag_dengue_classica")
        .alias("total_dengue_classica"),

        F.sum("flag_sinais_alarme")
        .alias("total_casos_sinais_alarme"),

        F.sum("flag_dengue_grave")
        .alias("total_casos_graves"),

        F.sum("flag_hospitalizado")
        .alias("total_hospitalizados"),

        F.sum("flag_obito")
        .alias("total_obitos"),

        F.countDistinct(
            F.when(
                F.col("flag_confirmado") == 1,
                F.col("ID_MN_RESI_CODIGO")
            )
        ).alias(
            "municipios_com_casos"
        )
    )
    .withColumn(
        "letalidade_pct",
        F.when(
            F.col("total_casos_confirmados") > 0,
            F.round(
                F.col("total_obitos")
                /
                F.col("total_casos_confirmados")
                * 100,
                2
            )
        ).otherwise(F.lit(0.0))
    )
)

# COMMAND ----------

# DBTITLE 1,38. GOLD QUALIDADE
# ==============================================================================
# 38. GOLD QUALIDADE
# ==============================================================================

print(f"[GOLD] Criando {GOLD_PREFIX}_data_quality...")

df_gold_quality = (
    gold_base
    .groupBy("_source_year")
    .agg(
        F.count("*")
        .alias("total_registros"),

        F.sum(
            F.when(
                F.col("DT_NOTIFIC_Parsed").isNull(),
                1
            ).otherwise(0)
        )
        .alias("datas_invalidas"),

        F.sum(
            F.when(
                F.col("ID_MN_RESI_CODIGO").isNull(),
                1
            ).otherwise(0)
        )
        .alias("municipios_nulos"),

        F.sum(
            F.when(
                F.col("CLASSI_FIN_Int").isNull(),
                1
            ).otherwise(0)
        )
        .alias("classificacao_nula"),

        F.sum(
            F.when(
                F.col("SEM_PRI_Int").isNull(),
                1
            ).otherwise(0)
        )
        .alias("semana_epidemiologica_nula"),

        F.sum(
            F.when(
                F.col("populacao_referencia").isNull(),
                1
            ).otherwise(0)
        )
        .alias("populacao_nao_encontrada")
    )
    .withColumn(
        "pct_data_invalida",
        F.round(
            F.col("datas_invalidas")
            /
            F.col("total_registros")
            * 100,
            2
        )
    )
    .withColumn(
        "pct_municipio_nulo",
        F.round(
            F.col("municipios_nulos")
            /
            F.col("total_registros")
            * 100,
            2
        )
    )
    .withColumn(
        "pct_classificacao_nula",
        F.round(
            F.col("classificacao_nula")
            /
            F.col("total_registros")
            * 100,
            2
        )
    )
    .withColumn(
        "pct_semana_nula",
        F.round(
            F.col("semana_epidemiologica_nula")
            /
            F.col("total_registros")
            * 100,
            2
        )
    )
    .withColumn(
        "pct_populacao_nao_encontrada",
        F.round(
            F.col("populacao_nao_encontrada")
            /
            F.col("total_registros")
            * 100,
            2
        )
    )
    .withColumn(
        "execution_id",
        F.lit(RUN_ID)
    )
    .withColumn(
        "processed_at",
        F.current_timestamp()
    )
)

# COMMAND ----------

# DBTITLE 1,39.1 TCC – CALENDÁRIO EPIDEMIOLÓGICO
# ==============================================================================
# 39.1. CALENDÁRIO EPIDEMIOLÓGICO
# ==============================================================================
# A semana epidemiológica (SE) vai de domingo a sábado. A SE 1 de um ano é a
# primeira semana que tem pelo menos 4 dias em janeiro (regra do Ministério
# da Saúde). Esse calendário é usado pelas análises de revisão dos dados e
# pelo canal endêmico (para criar a grade completa de semanas, inclusive as
# semanas sem nenhum caso).
# ==============================================================================

from datetime import date, timedelta


def inicio_ano_epidemiologico(ano):
    primeiro_jan = date(ano, 1, 1)
    dias_desde_domingo = (primeiro_jan.weekday() + 1) % 7  # domingo = 0
    inicio = primeiro_jan - timedelta(days=dias_desde_domingo)
    if dias_desde_domingo >= 4:  # semana com menos de 4 dias em janeiro
        inicio += timedelta(days=7)
    return inicio


anos_calendario = sorted(
    set(POPULATION_YEARS) | {int(a) for a in anos_analise if a is not None}
)

linhas_calendario = []
for ano in range(min(anos_calendario) - 1, max(anos_calendario) + 2):
    inicio = inicio_ano_epidemiologico(ano)
    n_semanas = (inicio_ano_epidemiologico(ano + 1) - inicio).days // 7
    for semana in range(1, n_semanas + 1):
        ini = inicio + timedelta(weeks=semana - 1)
        linhas_calendario.append((ano, semana, ini, ini + timedelta(days=6)))

df_cal_epi = spark.createDataFrame(
    linhas_calendario,
    "ano_epi int, semana_epi int, inicio_semana date, fim_semana date"
)

# Só semanas que já terminaram entram na análise
HOJE = datetime.now(timezone.utc).date()
ANO_CORRENTE = HOJE.year

print(f"[TCC] Calendário epidemiológico: {len(linhas_calendario)} semanas.")

# COMMAND ----------

# DBTITLE 1,39.2 TCC – ATRASO DE NOTIFICAÇÃO E DIGITAÇÃO
# ==============================================================================
# 39.2. ATRASO DE NOTIFICAÇÃO
# ==============================================================================
# atraso_notificacao = DT_NOTIFIC - DT_SIN_PRI   (sintoma -> notificação)
# atraso_digitacao   = DT_DIGITA  - DT_NOTIFIC   (notificação -> sistema),
#                      se a coluna DT_DIGITA existir no arquivo do SINAN.
# Valores negativos ou acima de 365 dias são tratados como erro de registro
# e contados à parte (n_invalidos).
# ==============================================================================

print(f"[GOLD] Criando {GOLD_PREFIX}_atraso_notificacao...")

dt_digita_col = first_existing_column(gold_base.columns, ["DT_DIGITA"])

base_atraso = (
    gold_base
    .filter(F.col("flag_caso_provavel") == 1)
    .withColumn(
        "_atraso_not",
        F.datediff("DT_NOTIFIC_Parsed", "DT_SIN_PRI_Parsed")
    )
    .withColumn(
        "_atraso_dig",
        F.datediff(parse_date_flexible(gold_base, dt_digita_col), F.col("DT_NOTIFIC_Parsed"))
        if dt_digita_col else F.lit(None).cast("int")
    )
)

for c in ["_atraso_not", "_atraso_dig"]:
    base_atraso = (
        base_atraso
        .withColumn(c + "_invalido", (F.col(c) < 0) | (F.col(c) > 365))
        .withColumn(c, F.when(F.col(c).between(0, 365), F.col(c)))
    )


def resumo_atraso(col, prefixo):
    return [
        F.count(col).alias(f"{prefixo}_n_validos"),
        F.sum(F.col(col + "_invalido").cast("int")).alias(f"{prefixo}_n_invalidos"),
        F.round(F.avg(col), 2).alias(f"{prefixo}_media_dias"),
        F.percentile_approx(col, 0.5).alias(f"{prefixo}_mediana_dias"),
        F.percentile_approx(col, 0.75).alias(f"{prefixo}_p75_dias"),
        F.percentile_approx(col, 0.9).alias(f"{prefixo}_p90_dias"),
        F.round(
            F.avg(F.when(F.col(col).isNotNull(), (F.col(col) <= 7).cast("int"))) * 100, 2
        ).alias(f"{prefixo}_pct_ate_7_dias"),
    ]


AGG_ATRASO = resumo_atraso("_atraso_not", "notificacao") + resumo_atraso("_atraso_dig", "digitacao")

df_gold_atraso = (
    base_atraso
    .groupBy("ano_analise")
    .agg(F.count("*").alias("casos_provaveis"), *AGG_ATRASO)
    .orderBy("ano_analise")
)

# Por semana: permite mostrar se o atraso aumenta durante o pico epidêmico
df_gold_atraso_semanal = (
    base_atraso
    .groupBy("ano_analise", "SEM_PRI_Int")
    .agg(F.count("*").alias("casos_provaveis"), *resumo_atraso("_atraso_not", "notificacao"))
)

print(f"[TCC] Coluna de digitação: {dt_digita_col or 'não existe no arquivo'}")

# COMMAND ----------

# DBTITLE 1,39.3 TCC – SNAPSHOTS E REVISÃO DOS DADOS (backfill)
# ==============================================================================
# 39.3. REVISÃO DOS DADOS AO LONGO DO TEMPO
# ==============================================================================
# Pergunta: quando o OpenDataSUS publica uma atualização, quanto das
# notificações de uma semana já está na base? (ex.: "com 2 semanas de idade,
# o dado tem só 60% do valor final").
#
# Como funciona:
#  1. A cada atualização da fonte, gravamos um SNAPSHOT das contagens
#     semanais (append, nunca sobrescreve). A "assinatura" (SHA-256 dos
#     arquivos) evita gravar o mesmo snapshot duas vezes.
#  2. Na primeira execução, tentamos recuperar snapshots antigos pelo time
#     travel da Delta (versões anteriores da gold_dengue_weekly), se o
#     VACUUM ainda não os apagou.
#  3. Comparamos cada snapshot com o snapshot mais recente da mesma semana,
#     considerando "consolidadas" só as semanas com SEMANAS_CONSOLIDACAO de idade.
#
# IMPORTANTE: o resultado fica melhor quanto mais snapshots existirem.
# Agende o Job (ex.: diário) o quanto antes – cada atualização da fonte vira
# um ponto de observação.
# ==============================================================================

import hashlib as _hashlib

manifesto_atual = get_latest_manifest_by_year()
anos_disponiveis = sorted(int(y) for y, _ in downloaded_paths)
assinatura_fonte = _hashlib.md5(
    "|".join(
        f"{a}:{(manifesto_atual.get(a) or {}).get('sha256', '')}"
        for a in anos_disponiveis
    ).encode()
).hexdigest()

# Data do snapshot = data de publicação mais recente da fonte (Last-Modified
# do OpenDataSUS). Se não houver, usa a data da execução.
from email.utils import parsedate_to_datetime

datas_publicacao = []
for m in manifesto_atual.values():
    try:
        datas_publicacao.append(parsedate_to_datetime(m.get("last_modified")).date())
    except Exception:
        pass
DATA_SNAPSHOT = max(datas_publicacao) if datas_publicacao else HOJE
print(f"[TCC] Data de referência do snapshot: {DATA_SNAPSHOT}")

schema_snapshot = (
    "run_id string, data_snapshot date, ano_epi int, semana_epi int, "
    "total_notificacoes bigint, casos_provaveis bigint, casos_confirmados bigint, "
    "obitos bigint, assinatura_fonte string, origem string"
)


def normalizar_semanal(df, run_id, data_snapshot, assinatura, origem):
    """Converte uma versão (atual ou antiga) da gold semanal para o formato
    do snapshot. Versões antigas tinham SEM_PRI_Int no formato AAAASS."""
    sem = F.col("SEM_PRI_Int").cast("int")
    cols = df.columns
    return (
        df.select(
            F.lit(run_id).alias("run_id"),
            F.lit(data_snapshot).cast("date").alias("data_snapshot"),
            F.when(sem >= 190001, F.floor(sem / 100)).otherwise(F.col("ano_analise")).cast("int").alias("ano_epi"),
            F.when(sem >= 190001, sem % 100).otherwise(sem).cast("int").alias("semana_epi"),
            F.col("total_notificacoes").cast("bigint").alias("total_notificacoes"),
            (F.col("casos_provaveis") if "casos_provaveis" in cols else F.lit(None)).cast("bigint").alias("casos_provaveis"),
            F.col("casos_confirmados").cast("bigint").alias("casos_confirmados"),
            F.col("obitos").cast("bigint").alias("obitos"),
            F.lit(assinatura).alias("assinatura_fonte"),
            F.lit(origem).alias("origem"),
        )
        .filter(F.col("semana_epi").between(1, 53) & F.col("ano_epi").isNotNull())
        # semanas repetidas (versões antigas sem a correção do ano) são somadas
        .groupBy("run_id", "data_snapshot", "ano_epi", "semana_epi", "assinatura_fonte", "origem")
        .agg(*[F.sum(c).alias(c) for c in ["total_notificacoes", "casos_provaveis", "casos_confirmados", "obitos"]])
        .select(*[s.split()[0] for s in schema_snapshot.split(", ")])
    )


# --- 1) Recuperar histórico pelo time travel (somente na primeira vez) -------
if not spark.catalog.tableExists(GOLD_SNAPSHOT) and spark.catalog.tableExists(GOLD_WEEKLY):
    try:
        versoes = (
            spark.sql(f"DESCRIBE HISTORY {GOLD_WEEKLY}")
            .select("version", F.to_date("timestamp").alias("dia"))
            .withColumn(
                "_rn",
                F.row_number().over(Window.partitionBy("dia").orderBy(F.desc("version")))
            )
            .filter("_rn = 1")  # uma versão por dia
            .collect()
        )
        recuperados = []
        for v in versoes:
            try:
                df_v = spark.sql(f"SELECT * FROM {GOLD_WEEKLY} VERSION AS OF {v['version']}")
                # collect() força a leitura agora: se os arquivos já foram
                # apagados pelo VACUUM, o erro acontece aqui e a versão é pulada.
                recuperados += normalizar_semanal(
                    df_v, f"timetravel_v{v['version']}", v["dia"],
                    f"timetravel_v{v['version']}", "delta_time_travel"
                ).collect()
            except Exception as e:
                print(f"[TCC] Versão {v['version']} indisponível (provável VACUUM): {str(e)[:80]}")
        if recuperados:
            spark.createDataFrame(recuperados, schema_snapshot) \
                .write.format("delta").mode("append").saveAsTable(GOLD_SNAPSHOT)
            n_rec = len({r["data_snapshot"] for r in recuperados})
            print(f"[TCC] Snapshots recuperados do time travel: {n_rec} datas")
    except Exception as e:
        print(f"[TCC] Não foi possível ler o histórico da Delta: {e}")

# --- 2) Snapshot desta execução ------------------------------------------------
ja_existe = (
    spark.catalog.tableExists(GOLD_SNAPSHOT)
    and spark.table(GOLD_SNAPSHOT).filter(F.col("assinatura_fonte") == assinatura_fonte).limit(1).count() > 0
)

if ja_existe:
    print("[TCC] Snapshot desta versão da fonte já existe; nada a gravar.")
else:
    (
        normalizar_semanal(df_gold_weekly, RUN_ID, DATA_SNAPSHOT, assinatura_fonte, "pipeline")
        .write.format("delta").mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(GOLD_SNAPSHOT)
    )
    print(f"[TCC] Snapshot gravado em {GOLD_SNAPSHOT} (assinatura {assinatura_fonte[:10]}...).")

# --- 3) Revisão: cada snapshot comparado com o valor mais recente --------------
w_semana = Window.partitionBy("ano_epi", "semana_epi")

df_gold_revisao = (
    spark.table(GOLD_SNAPSHOT)
    .join(df_cal_epi, ["ano_epi", "semana_epi"])
    .withColumn("idade_semanas", F.floor(F.datediff("data_snapshot", "fim_semana") / 7).cast("int"))
    .filter(F.col("idade_semanas") >= 0)
    .withColumn("n_snapshots", F.count("*").over(w_semana))
    .withColumn("notificacoes_final", F.max_by("total_notificacoes", "data_snapshot").over(w_semana))
    .withColumn("idade_semanas_final", F.max("idade_semanas").over(w_semana))
    .withColumn(
        "pct_do_final",
        F.when(F.col("notificacoes_final") > 0,
               F.round(F.col("total_notificacoes") / F.col("notificacoes_final") * 100, 2))
    )
)

df_gold_revisao_resumo = (
    df_gold_revisao
    .filter(
        (F.col("idade_semanas_final") >= SEMANAS_CONSOLIDACAO)
        & (F.col("notificacoes_final") > 0)
        & (F.col("idade_semanas") < F.col("idade_semanas_final"))
        & (F.col("idade_semanas") <= 26)
    )
    .groupBy("idade_semanas")
    .agg(
        F.count("*").alias("n_observacoes"),
        F.round(F.percentile_approx("pct_do_final", 0.5), 2).alias("pct_do_final_mediana"),
        F.round(F.percentile_approx("pct_do_final", 0.1), 2).alias("pct_do_final_p10"),
        F.round(F.percentile_approx("pct_do_final", 0.9), 2).alias("pct_do_final_p90"),
    )
    .orderBy("idade_semanas")
)

n_snap = spark.table(GOLD_SNAPSHOT).select("data_snapshot").distinct().count()
print(f"[TCC] Snapshots distintos disponíveis: {n_snap}")
if n_snap < 4:
    print("[TCC] Ainda há poucos snapshots; o resumo de revisão fica mais confiável com o tempo.")

# COMMAND ----------

# DBTITLE 1,39.4 TCC – CANAL ENDÊMICO (DIAGRAMA DE CONTROLE)
# ==============================================================================
# 39.4. CANAL ENDÊMICO
# ==============================================================================
# Para cada ano-alvo e semana, compara a incidência semanal com a dos
# MESMOS semanas nos anos ANTERIORES (até JANELA_ANOS_CANAL anos, sem olhar
# o futuro e sem usar o próprio ano). Dois métodos clássicos:
#   * Quartis (zonas): êxito < Q1 <= segurança < Q2 <= alerta < Q3 <= epidêmica
#   * Média + 1,96 desvio-padrão (limite superior)
# Anos epidêmicos podem ser excluídos do histórico via ANOS_EXCLUIDOS_CANAL.
# Grade completa município x semana: semanas sem caso entram com zero
# (sem isso, a média histórica seria superestimada).
# ==============================================================================

print("[GOLD] Criando canal endêmico...")


def canal_endemico(df, chaves):
    """df: chaves + ano_epi + semana_epi + incidencia (grade completa)."""
    t, h = df.alias("t"), df.alias("h")
    cond = (
        (F.col("t.semana_epi") == F.col("h.semana_epi"))
        & (F.col("h.ano_epi") < F.col("t.ano_epi"))
        & (F.col("h.ano_epi") >= F.col("t.ano_epi") - JANELA_ANOS_CANAL)
    )
    for k in chaves:
        cond = cond & (F.col(f"t.{k}") == F.col(f"h.{k}"))
    if ANOS_EXCLUIDOS_CANAL:
        cond = cond & ~F.col("h.ano_epi").isin(ANOS_EXCLUIDOS_CANAL)

    outras = [c for c in df.columns if c not in chaves + ["ano_epi", "semana_epi"]]
    canal = (
        t.join(h, cond, "left")
        .groupBy(*[F.col(f"t.{c}").alias(c) for c in chaves + ["ano_epi", "semana_epi"] + outras])
        .agg(
            F.countDistinct("h.ano_epi").alias("n_anos_historico"),
            F.avg("h.incidencia").alias("media_historica"),
            F.stddev_samp("h.incidencia").alias("dp_historico"),
            F.percentile_approx("h.incidencia", 0.25).alias("q1"),
            F.percentile_approx("h.incidencia", 0.50).alias("q2_mediana"),
            F.percentile_approx("h.incidencia", 0.75).alias("q3"),
        )
        .withColumn("limite_superior_dp", F.col("media_historica") + 1.96 * F.col("dp_historico"))
    )
    suficiente = F.col("n_anos_historico") >= MIN_ANOS_HISTORICO
    return (
        canal
        .withColumn(
            "zona_quartis",
            F.when(~suficiente, "Histórico insuficiente")
            .when(F.col("incidencia") > F.col("q3"), "Epidêmica")
            .when(F.col("incidencia") > F.col("q2_mediana"), "Alerta")
            .when(F.col("incidencia") > F.col("q1"), "Segurança")
            .otherwise("Êxito")
        )
        .withColumn(
            "acima_limite_dp",
            F.when(suficiente, F.col("incidencia") > F.col("limite_superior_dp"))
        )
    )


# --- Grade estadual ------------------------------------------------------------
semanas_encerradas = (
    df_cal_epi
    # Só anos cujo arquivo do SINAN foi carregado: um ano sem dados entraria
    # no histórico como "zero casos" e puxaria a média para baixo.
    .filter(F.col("ano_epi").isin(anos_disponiveis) & (F.col("fim_semana") < F.lit(HOJE)))
    .select("ano_epi", "semana_epi")
)

grade_uf = (
    semanas_encerradas
    .join(
        # semanal com TODOS os anos (histórico do canal), não só 2022+
        gold_base_full
        .groupBy(
            F.col("ano_analise").alias("ano_epi"),
            F.col("SEM_PRI_Int").alias("semana_epi"),
        )
        .agg(F.sum("flag_caso_provavel").alias("casos_provaveis")),
        ["ano_epi", "semana_epi"], "left"
    )
    .join(pop_mg_ano.withColumnRenamed("_ano_pop", "ano_epi"), "ano_epi", "left")
    .fillna(0, subset=["casos_provaveis"])
    .withColumn("incidencia", F.col("casos_provaveis") / F.col("populacao_mg") * 100000)
    .withColumn("uf", F.lit(UF_SIGLA))
)

df_gold_canal_uf = canal_endemico(grade_uf, ["uf"])

# --- Grade municipal -------------------------------------------------------------
casos_mun_semana = (
    gold_base_full
    .groupBy(
        F.col("ID_MN_RESI_CODIGO").alias("municipio_codigo_6"),
        F.col("ano_analise").alias("ano_epi"),
        F.col("SEM_PRI_Int").alias("semana_epi"),
    )
    .agg(
        F.sum("flag_caso_provavel").alias("casos_provaveis"),
        F.sum("flag_confirmado").alias("casos_confirmados"),
    )
)

grade_mun = (
    spark.table(POPULATION_TABLE)
    .select(
        "municipio_codigo_6", "municipio_nome",
        F.col("ano_populacao").alias("ano_epi"),
        F.col("populacao").alias("populacao")
    )
    .filter(F.col("populacao") > 0)
    .join(semanas_encerradas, "ano_epi")
    .join(casos_mun_semana, ["municipio_codigo_6", "ano_epi", "semana_epi"], "left")
    .fillna(0, subset=["casos_provaveis", "casos_confirmados"])
    .withColumn("incidencia", F.col("casos_provaveis") / F.col("populacao") * 100000)
)

df_gold_canal_mun = canal_endemico(grade_mun, ["municipio_codigo_6"])

# COMMAND ----------

# DBTITLE 1,39.5 TCC – AVALIAÇÃO DAS REGRAS DE ALERTA
# ==============================================================================
# 39.5. AVALIAÇÃO DAS REGRAS DE ALERTA
# ==============================================================================
# Verdade de referência: município-ano com incidência anual de casos
# prováveis >= LIMIAR_ALTA_INCIDENCIA por 100 mil hab. (faixa de "alta
# incidência" usada pelo Ministério da Saúde).
#
# Regras comparadas (todas por município e semana):
#   A_regra_original : >= 20 confirmados na semana e alta >= 25% vs semana
#                      anterior (regra MÉDIO/ALTO do dashboard; agora com a
#                      semana anterior de fato, inclusive semanas com zero)
#   B_canal_quartis  : incidência na zona epidêmica (> Q3)
#   C_canal_media_dp : incidência > média + 1,96 DP
#   (B e C exigem SEMANAS_CONSECUTIVAS_ALERTA semanas seguidas acima do limite)
#
# Métricas: matriz de confusão, sensibilidade, especificidade, VPP, F1 e
# antecedência (semanas entre o 1º alerta e o pico do município).
# Só entram anos completos e com histórico suficiente para B e C, para que
# as três regras sejam avaliadas exatamente no mesmo conjunto.
# ==============================================================================

print("[GOLD] Avaliando regras de alerta...")

w_mun = Window.partitionBy("municipio_codigo_6").orderBy("ano_epi", "semana_epi")

alertas_semanais = (
    df_gold_canal_mun
    .withColumn("_conf_ant", F.lag("casos_confirmados").over(w_mun))
    .withColumn(
        "alerta_A_regra_original",
        (F.col("casos_confirmados") >= 20)
        & (F.col("_conf_ant") > 0)
        & ((F.col("casos_confirmados") - F.col("_conf_ant")) / F.col("_conf_ant") >= 0.25)
    )
    .withColumn("_b", (F.col("zona_quartis") == "Epidêmica").cast("int"))
    .withColumn("_c", F.coalesce(F.col("acima_limite_dp"), F.lit(False)).cast("int"))
    # alerta só quando o limite é ultrapassado em N semanas seguidas
    .withColumn(
        "alerta_B_canal_quartis",
        F.sum("_b").over(w_mun.rowsBetween(-(SEMANAS_CONSECUTIVAS_ALERTA - 1), 0))
        == SEMANAS_CONSECUTIVAS_ALERTA
    )
    .withColumn(
        "alerta_C_canal_media_dp",
        F.sum("_c").over(w_mun.rowsBetween(-(SEMANAS_CONSECUTIVAS_ALERTA - 1), 0))
        == SEMANAS_CONSECUTIVAS_ALERTA
    )
    .drop("_b", "_c", "_conf_ant")
)

REGRAS = ["A_regra_original", "B_canal_quartis", "C_canal_media_dp"]

df_gold_alertas_mun_ano = (
    alertas_semanais
    .groupBy("municipio_codigo_6", "municipio_nome", "ano_epi", "populacao")
    .agg(
        F.sum("casos_provaveis").alias("casos_provaveis_ano"),
        # max: a semana 53 raramente tem histórico e não deve excluir o ano
        F.max("n_anos_historico").alias("n_anos_historico"),
        F.count("*").alias("semanas_observadas"),
        F.max_by("semana_epi", "casos_provaveis").alias("semana_pico"),
        *[F.min(F.when(F.col(f"alerta_{r}"), F.col("semana_epi"))).alias(f"semana_alerta_{r}") for r in REGRAS],
    )
    .withColumn("incidencia_anual_100mil", F.round(F.col("casos_provaveis_ano") / F.col("populacao") * 100000, 2))
    .withColumn("alta_incidencia", F.col("incidencia_anual_100mil") >= LIMIAR_ALTA_INCIDENCIA)
)

# entra_avaliacao fica gravada na tabela: o notebook 03 usa exatamente o mesmo
# conjunto de município-ano para o bootstrap e o teste de McNemar.
df_gold_alertas_mun_ano = df_gold_alertas_mun_ano.withColumn(
    "entra_avaliacao",
    (F.col("ano_epi") >= ANO_INICIO_ANALISE)
    & (F.col("ano_epi") < ANO_CORRENTE)
    & (F.col("n_anos_historico") >= MIN_ANOS_HISTORICO)
    & (F.col("semanas_observadas") >= 52)
)
base_avaliacao = df_gold_alertas_mun_ano.filter(F.col("entra_avaliacao"))


def com_ic_wilson(df):
    """IC 95% de Wilson para sensibilidade, especificidade e VPP (em %).
    Wilson se comporta bem com proporções perto de 0 ou 100% e n pequeno."""
    z = 1.96
    for nome, num, den in [
        ("sensibilidade", F.col("VP"), F.col("VP") + F.col("FN")),
        ("especificidade", F.col("VN"), F.col("VN") + F.col("FP")),
        ("vpp", F.col("VP"), F.col("VP") + F.col("FP")),
    ]:
        n = den.cast("double")
        p = num.cast("double") / n
        centro = (p + z * z / (2 * n)) / (1 + z * z / n)
        meia = z * F.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
        df = (
            df.withColumn(f"{nome}_ic95_inf", F.when(n > 0, F.round((centro - meia) * 100, 2)))
            .withColumn(f"{nome}_ic95_sup", F.when(n > 0, F.round((centro + meia) * 100, 2)))
        )
    return df

avaliacoes = []
for r in REGRAS:
    alertou = F.col(f"semana_alerta_{r}").isNotNull()
    antecedencia = F.col("semana_pico") - F.col(f"semana_alerta_{r}")
    avaliacoes.append(
        base_avaliacao.agg(
            F.lit(r).alias("regra"),
            F.count("*").alias("municipios_ano_avaliados"),
            F.sum((alertou & F.col("alta_incidencia")).cast("int")).alias("VP"),
            F.sum((alertou & ~F.col("alta_incidencia")).cast("int")).alias("FP"),
            F.sum((~alertou & F.col("alta_incidencia")).cast("int")).alias("FN"),
            F.sum((~alertou & ~F.col("alta_incidencia")).cast("int")).alias("VN"),
            F.percentile_approx(
                F.when(alertou & F.col("alta_incidencia"), antecedencia), 0.5
            ).alias("antecedencia_mediana_semanas"),
            F.round(
                F.avg(F.when(alertou & F.col("alta_incidencia"), (antecedencia > 0).cast("int"))) * 100, 2
            ).alias("pct_alertas_antes_do_pico"),
        )
    )

df_gold_avaliacao_alertas = (
    reduce(lambda a, b: a.unionByName(b), avaliacoes)
    .withColumn("sensibilidade_pct", F.round(F.col("VP") / (F.col("VP") + F.col("FN")) * 100, 2))
    .withColumn("especificidade_pct", F.round(F.col("VN") / (F.col("VN") + F.col("FP")) * 100, 2))
    .withColumn("vpp_pct", F.round(F.col("VP") / (F.col("VP") + F.col("FP")) * 100, 2))
    .withColumn(
        "f1",
        F.round(2 * F.col("VP") / (2 * F.col("VP") + F.col("FP") + F.col("FN")), 4)
    )
    .withColumn("limiar_alta_incidencia", F.lit(LIMIAR_ALTA_INCIDENCIA))
    .withColumn("semanas_consecutivas", F.lit(SEMANAS_CONSECUTIVAS_ALERTA))
)
df_gold_avaliacao_alertas = com_ic_wilson(df_gold_avaliacao_alertas)

# COMMAND ----------

# DBTITLE 1,39.5b TCC – ALERTAS EM TEMPO REAL (reconstrução "as-of")
# ==============================================================================
# 39.5b. ALERTAS COM A INFORMAÇÃO QUE EXISTIA NA SEMANA (reconstrução "as-of")
# ==============================================================================
# Pergunta: o canal endêmico continua detectando surtos quando o alerta é
# calculado com dado INCOMPLETO, isto é, só com os casos já notificados na época?
#
# Como funciona (sem depender de snapshots antigos da fonte):
#   * Os limites do canal (Q1/Q2/Q3, média e desvio-padrão) vêm do histórico
#     FINAL de anos anteriores (seção 39.4): no mundo real, esses anos já estão
#     consolidados quando o alerta é emitido.
#   * A incidência da semana S, porém, é recalculada usando apenas os casos cuja
#     data de DISPONIBILIDADE (DT_DIGITA, ou DT_NOTIFIC conforme o widget
#     "data_disponibilidade") é <= fim da semana S + D semanas, em que
#     D = defasagem de informação (DEFASAGENS_INFORMACAO). O cenário "final"
#     usa todos os casos e reproduz a avaliação da seção 39.5.
#   * Para cada defasagem há duas versões: "bruto" (só o que já estava na base)
#     e "nowcast" (o bruto corrigido pela completude histórica da defasagem,
#     ver abaixo). A pergunta central do trabalho é: o nowcast recupera a
#     capacidade de detecção que o atraso de notificação tira do alerta?
#   * A "verdade de referência" (município-ano com incidência anual alta) e a
#     semana de pico continuam sendo calculadas com o dado FINAL.
#   * Cada regra (B quartis, C média+DP) é avaliada para cada limiar em
#     LIMIARES_SENSIBILIDADE. A regra A (confirmados) não entra aqui porque usa
#     outro insumo; comparar regras com insumos diferentes não seria justo.
#
# NOWCAST: a fração dos casos de uma semana que já está na base depois de D
# semanas (p) é estimada SOMENTE com anos anteriores ao ano avaliado (sem olhar o
# futuro). O nowcast da semana é  casos_conhecidos / p.  A estimativa de p é
# agregada para o estado inteiro e não varia por semana do ano; municípios
# pequenos têm muito ruído. Declarar essas limitações no artigo.
#
# Limitação geral: a reconstrução usa a data de digitação ATUAL do registro. Se o
# registro foi alterado depois, a data pode não refletir o primeiro momento em
# que ele apareceu na base pública.
# ==============================================================================

print("[GOLD] Avaliando alertas com informação disponível em tempo real...")

cal_fim_semana = df_cal_epi.select("ano_epi", "semana_epi", "fim_semana")

_col_disponivel = (
    F.col("DT_DISPONIVEL")
    if (DATA_DISPONIBILIDADE == "DT_DIGITA" and "DT_DISPONIVEL" in gold_base_full.columns)
    else F.col("DT_NOTIFIC_Parsed")
)
print(f"[GOLD] Data de disponibilidade usada nas análises em tempo real: {DATA_DISPONIBILIDADE}")

base_rt = (
    gold_base_full
    .filter(
        (F.col("flag_caso_provavel") == 1)
        & _col_disponivel.isNotNull()
        & F.col("ID_MN_RESI_CODIGO").isNotNull()
    )
    .select(
        F.col("ID_MN_RESI_CODIGO").alias("municipio_codigo_6"),
        F.col("ano_analise").alias("ano_epi"),
        F.col("SEM_PRI_Int").alias("semana_epi"),
        _col_disponivel.alias("data_disponivel"),
    )
    .join(cal_fim_semana, ["ano_epi", "semana_epi"])
    # dias entre o fim da semana de sintomas e a data em que o caso aparece na base
    .withColumn("dias_ate_disp", F.datediff("data_disponivel", "fim_semana"))
    # defasagem em semanas inteiras (0 = já estava na base ao fim da própria semana)
    .withColumn(
        "lag_sem",
        F.greatest(F.lit(0), F.ceil(F.col("dias_ate_disp") / 7)).cast("int")
    )
)


# --- Fatores de completude (base do nowcast) ----------------------------------
def calcular_fatores_completude(contagens, anos_alvo, defasagens, janela, ano_corrente):
    """contagens: {ano_epi: {lag_semanas: n_casos}} (estado inteiro).
    Para cada ano-alvo Y e defasagem D devolve a fração dos casos que já estava
    na base após D semanas, estimada só com os anos de Y-janela a Y-1 (e nunca
    com o ano corrente, ainda incompleto). Sem histórico -> sem fator."""
    saida = []
    for ano in anos_alvo:
        refs = [
            a for a in sorted(contagens)
            if ano - janela <= a < ano and a < ano_corrente
        ]
        total = sum(sum(contagens[a].values()) for a in refs)
        if not refs or total <= 0:
            continue
        for d in defasagens:
            acumulado = sum(n for a in refs for lag, n in contagens[a].items() if lag <= d)
            saida.append((int(ano), int(d), acumulado / total, ",".join(str(a) for a in refs)))
    return saida


_contagens = {}
for _r in base_rt.groupBy("ano_epi", "lag_sem").count().collect():
    _contagens.setdefault(int(_r["ano_epi"]), {})[int(_r["lag_sem"])] = int(_r["count"])

fatores_lista = calcular_fatores_completude(
    _contagens,
    sorted(_contagens),
    [int(d) for d in DEFASAGENS_INFORMACAO],
    JANELA_ANOS_CANAL,
    ANO_CORRENTE,
)

df_fatores_completude = spark.createDataFrame(
    fatores_lista,
    "ano_epi int, defasagem_semanas int, p_completude double, anos_referencia string"
)
print(f"[GOLD] Fatores de completude calculados: {len(fatores_lista)} (ano x defasagem).")

REGRAS_RT = [
    # (nome da regra, coluna 0/1 de acima-do-limite, coluna da 1ª semana de alerta)
    ("B_canal_quartis", "_b", "sem_alerta_B"),
    ("C_canal_media_dp", "_c", "sem_alerta_C"),
]


def cenario_rt(defasagem, nowcast=False):
    """Grade município x semana com a incidência conhecida na época.
    defasagem=None -> dado final (todos os casos).
    nowcast=True   -> casos conhecidos divididos pela completude histórica."""
    d = df_gold_canal_mun

    if defasagem is None:
        d = d.withColumn("casos_rt", F.col("casos_provaveis"))
    else:
        conhecidos = (
            base_rt
            .filter(F.col("dias_ate_disp") <= 7 * int(defasagem))
            .groupBy("municipio_codigo_6", "ano_epi", "semana_epi")
            .agg(F.count("*").alias("casos_rt"))
        )
        d = (
            d.join(conhecidos, ["municipio_codigo_6", "ano_epi", "semana_epi"], "left")
            .fillna(0, subset=["casos_rt"])
        )
        if nowcast:
            fator = (
                df_fatores_completude
                .filter(F.col("defasagem_semanas") == int(defasagem))
                .select("ano_epi", "p_completude")
            )
            d = (
                d.join(fator, "ano_epi", "left")
                .withColumn(
                    "casos_rt",
                    F.when(F.col("p_completude") > 0, F.col("casos_rt") / F.col("p_completude"))
                    .otherwise(F.col("casos_rt"))
                )
                .drop("p_completude")
            )

    suficiente = F.col("n_anos_historico") >= MIN_ANOS_HISTORICO
    d = d.withColumn("incidencia_rt", F.col("casos_rt") / F.col("populacao") * 100000)

    return (
        d
        .withColumn(
            "_b",
            F.coalesce((suficiente & (F.col("incidencia_rt") > F.col("q3"))).cast("int"), F.lit(0))
        )
        .withColumn(
            "_c",
            F.coalesce(
                (suficiente & (F.col("incidencia_rt") > F.col("limite_superior_dp"))).cast("int"),
                F.lit(0)
            )
        )
    )


def avaliar_cenario_rt(defasagem, nowcast=False):
    metodo = "final" if defasagem is None else ("nowcast" if nowcast else "bruto")
    rotulo = "final" if defasagem is None else f"D{int(defasagem)}_{metodo}"
    janela = w_mun.rowsBetween(-(SEMANAS_CONSECUTIVAS_ALERTA - 1), 0)

    d = cenario_rt(defasagem, nowcast)
    for _, flag, _ in REGRAS_RT:
        # alerta só quando o limite é ultrapassado em N semanas seguidas
        d = d.withColumn(
            f"alerta{flag}",
            F.sum(flag).over(janela) == SEMANAS_CONSECUTIVAS_ALERTA
        )

    mun_ano = (
        d.groupBy("municipio_codigo_6", "ano_epi", "populacao")
        .agg(
            F.sum("casos_provaveis").alias("casos_ano"),
            F.max("n_anos_historico").alias("n_anos_historico"),
            F.count("*").alias("semanas_observadas"),
            F.max_by("semana_epi", "casos_provaveis").alias("semana_pico"),
            *[
                F.min(F.when(F.col(f"alerta{flag}"), F.col("semana_epi"))).alias(col_sem)
                for _, flag, col_sem in REGRAS_RT
            ],
        )
        .withColumn("incid_anual", F.col("casos_ano") / F.col("populacao") * 100000)
        .filter(
            (F.col("ano_epi") >= ANO_INICIO_ANALISE)
            & (F.col("ano_epi") < ANO_CORRENTE)
            & (F.col("n_anos_historico") >= MIN_ANOS_HISTORICO)
            & (F.col("semanas_observadas") >= 52)
        )
    )

    # Uma única passada pelos dados: todas as combinações regra x limiar
    aggs = [F.count("*").alias("n")]
    for regra, _, col_sem in REGRAS_RT:
        alertou = F.col(col_sem).isNotNull()
        antecedencia = F.col("semana_pico") - F.col(col_sem)
        for lim in LIMIARES_SENSIBILIDADE:
            alta = F.col("incid_anual") >= lim
            k = f"{regra}__{int(lim)}"
            aggs += [
                F.sum((alertou & alta).cast("int")).alias(f"{k}__VP"),
                F.sum((alertou & ~alta).cast("int")).alias(f"{k}__FP"),
                F.sum((~alertou & alta).cast("int")).alias(f"{k}__FN"),
                F.sum((~alertou & ~alta).cast("int")).alias(f"{k}__VN"),
                F.percentile_approx(F.when(alertou & alta, antecedencia), 0.5).alias(f"{k}__ant"),
                F.avg(F.when(alertou & alta, (antecedencia > 0).cast("int"))).alias(f"{k}__antes"),
            ]

    res = mun_ano.agg(*aggs).first()

    linhas = []
    for regra, _, _ in REGRAS_RT:
        for lim in LIMIARES_SENSIBILIDADE:
            k = f"{regra}__{int(lim)}"
            ant, antes = res[f"{k}__ant"], res[f"{k}__antes"]
            linhas.append((
                rotulo,
                metodo,
                None if defasagem is None else int(defasagem),
                regra,
                float(lim),
                int(res["n"] or 0),
                int(res[f"{k}__VP"] or 0),
                int(res[f"{k}__FP"] or 0),
                int(res[f"{k}__FN"] or 0),
                int(res[f"{k}__VN"] or 0),
                float(ant) if ant is not None else None,
                round(float(antes) * 100, 2) if antes is not None else None,
            ))
    return linhas


schema_alertas_rt = (
    "cenario string, metodo string, defasagem_semanas int, regra string, limiar_alta_incidencia double, "
    "municipios_ano_avaliados bigint, VP bigint, FP bigint, FN bigint, VN bigint, "
    "antecedencia_mediana_semanas double, pct_alertas_antes_do_pico double"
)

linhas_alertas_rt = []
print("[GOLD]   cenário de informação: final (referência)")
linhas_alertas_rt += avaliar_cenario_rt(None)
for _defasagem in DEFASAGENS_INFORMACAO:
    for _nowcast in (False, True):
        _nome = "nowcast" if _nowcast else "bruto"
        print(f"[GOLD]   cenário: {_defasagem} semana(s) de defasagem, {_nome}")
        linhas_alertas_rt += avaliar_cenario_rt(_defasagem, _nowcast)


def _razao_pct(num, den):
    # F.when evita divisão por zero (que falha com ANSI mode ligado)
    return F.when(den > 0, F.round(num / den * 100, 2))


df_gold_alertas_rt = (
    spark.createDataFrame(linhas_alertas_rt, schema_alertas_rt)
    .withColumn("sensibilidade_pct", _razao_pct(F.col("VP"), F.col("VP") + F.col("FN")))
    .withColumn("especificidade_pct", _razao_pct(F.col("VN"), F.col("VN") + F.col("FP")))
    .withColumn("vpp_pct", _razao_pct(F.col("VP"), F.col("VP") + F.col("FP")))
    .withColumn(
        "f1",
        F.when(
            (2 * F.col("VP") + F.col("FP") + F.col("FN")) > 0,
            F.round(2 * F.col("VP") / (2 * F.col("VP") + F.col("FP") + F.col("FN")), 4)
        )
    )
    .withColumn("semanas_consecutivas", F.lit(SEMANAS_CONSECUTIVAS_ALERTA))
    .orderBy("limiar_alta_incidencia", "regra", "defasagem_semanas", "metodo")
)
df_gold_alertas_rt = com_ic_wilson(df_gold_alertas_rt)

# COMMAND ----------

# DBTITLE 1,39.5c TCC – NOWCASTING DO ATRASO DE NOTIFICAÇÃO (estado)
# ==============================================================================
# 39.5c. NOWCASTING: quão bem se recupera o número real de casos de cada semana?
# ==============================================================================
# Para o estado inteiro, compara por semana epidemiológica e defasagem D:
#   casos_final    : casos da semana com a base completa (referência)
#   casos_bruto    : casos que já estavam na base D semanas após o fim da semana
#   casos_nowcast  : casos_bruto / p   (p = completude histórica da defasagem D,
#                    estimada só com anos anteriores)
#   erro_pct_*     : erro relativo com sinal (negativo = subestimação)
# O resumo traz o erro absoluto mediano de cada método e em que % das semanas o
# nowcast ficou mais perto do valor final que o dado bruto.
# ==============================================================================

print("[GOLD] Calculando nowcast estadual...")

_agg_nc = [F.count("*").alias("casos_final")] + [
    F.sum((F.col("dias_ate_disp") <= 7 * int(d)).cast("int")).alias(f"bruto_D{int(d)}")
    for d in DEFASAGENS_INFORMACAO
]
_semanal_estado = base_rt.groupBy("ano_epi", "semana_epi").agg(*_agg_nc).collect()
_fat = {(f[0], f[1]): f[2] for f in fatores_lista}

linhas_nowcast = []
for _r in _semanal_estado:
    for _d in DEFASAGENS_INFORMACAO:
        _final = int(_r["casos_final"])
        _bruto = int(_r[f"bruto_D{int(_d)}"] or 0)
        _p = _fat.get((int(_r["ano_epi"]), int(_d)))
        _now = (_bruto / _p) if (_p and _p > 0) else None
        linhas_nowcast.append((
            int(_r["ano_epi"]), int(_r["semana_epi"]), int(_d),
            _final, _bruto,
            float(_now) if _now is not None else None,
            float(_p) if _p is not None else None,
            round((_bruto - _final) / _final * 100, 2) if _final else None,
            round((_now - _final) / _final * 100, 2) if (_now is not None and _final) else None,
        ))

df_gold_nowcast = spark.createDataFrame(
    linhas_nowcast,
    "ano_epi int, semana_epi int, defasagem_semanas int, casos_final long, casos_bruto long, "
    "casos_nowcast double, p_completude double, erro_pct_bruto double, erro_pct_nowcast double"
).orderBy("ano_epi", "semana_epi", "defasagem_semanas")

df_gold_nowcast_resumo = (
    df_gold_nowcast
    .filter(
        (F.col("ano_epi") >= ANO_INICIO_ANALISE)
        & (F.col("ano_epi") < ANO_CORRENTE)
        & (F.col("casos_final") >= NOWCAST_MIN_CASOS)
        & F.col("casos_nowcast").isNotNull()
    )
    .groupBy("defasagem_semanas")
    .agg(
        F.count("*").alias("n_semanas"),
        F.round(F.percentile_approx(F.abs("erro_pct_bruto"), 0.5), 2).alias("erro_abs_mediano_bruto_pct"),
        F.round(F.percentile_approx(F.abs("erro_pct_nowcast"), 0.5), 2).alias("erro_abs_mediano_nowcast_pct"),
        F.round(F.percentile_approx("erro_pct_bruto", 0.5), 2).alias("vies_mediano_bruto_pct"),
        F.round(F.percentile_approx("erro_pct_nowcast", 0.5), 2).alias("vies_mediano_nowcast_pct"),
        F.round(
            F.avg((F.abs("erro_pct_nowcast") < F.abs("erro_pct_bruto")).cast("int")) * 100, 2
        ).alias("pct_semanas_nowcast_mais_proximo"),
    )
    .orderBy("defasagem_semanas")
)

# COMMAND ----------

# DBTITLE 1,39.6 TCC – COMPLETUDE DAS VARIÁVEIS (Romero & Cunha, 2006)
# ==============================================================================
# 39.6. COMPLETUDE
# ==============================================================================
# % de campos em branco ou "ignorado" por variável e ano, com a escala de
# Romero & Cunha (2006): incompletude < 5% excelente; 5–10% bom;
# 10–20% regular; 20–50% ruim; >= 50% muito ruim.
# Cada variável usa o denominador em que ela é aplicável (ex.: evolução e
# hospitalização só fazem sentido para casos confirmados).
# ==============================================================================

print(f"[GOLD] Criando {GOLD_PREFIX}_completude...")

todos = F.lit(True)
confirmados = F.col("flag_confirmado") == 1
classificados = F.col("CLASSI_FIN_Int").isNotNull()

VARIAVEIS_COMPLETUDE = [
    # (variável, denominador, em_branco, ignorado)
    ("sexo", todos, F.col("CS_SEXO_PADRAO").isNull(), ~F.col("CS_SEXO_PADRAO").isin("M", "F")),
    ("raca_cor", todos, F.col("CS_RACA_PADRAO").isNull() | (F.col("CS_RACA_PADRAO") == ""), F.col("CS_RACA_PADRAO") == "9"),
    ("idade", todos, F.col("idade_anos").isNull(), F.lit(False)),
    ("municipio_residencia", todos, F.col("ID_MN_RESI_CODIGO").isNull(), F.lit(False)),
    ("data_inicio_sintomas", todos, F.col("DT_SIN_PRI_Parsed").isNull(), F.lit(False)),
    ("classificacao_final", todos, F.col("CLASSI_FIN_Int").isNull(), F.lit(False)),
    ("criterio_confirmacao", classificados, F.col("CRITERIO_Int").isNull(), F.lit(False)),
    ("evolucao", confirmados, F.col("EVOLUCAO_Int").isNull(), F.col("EVOLUCAO_Int") == 9),
    ("hospitalizacao", confirmados, F.col("HOSPITALIZ_Int").isNull(), F.col("HOSPITALIZ_Int") == 9),
]

aggs = []
for nome, den, branco, ignorado in VARIAVEIS_COMPLETUDE:
    aggs += [
        F.sum(den.cast("int")).alias(f"{nome}__den"),
        F.sum((den & branco).cast("int")).alias(f"{nome}__branco"),
        F.sum((den & ~branco & F.coalesce(ignorado, F.lit(False))).cast("int")).alias(f"{nome}__ignorado"),
    ]

linhas_comp = []
for row in gold_base.groupBy("_source_year").agg(*aggs).collect():
    for nome, *_ in VARIAVEIS_COMPLETUDE:
        den = row[f"{nome}__den"] or 0
        br = row[f"{nome}__branco"] or 0
        ig = row[f"{nome}__ignorado"] or 0
        pct = round((br + ig) / den * 100, 2) if den else None
        if pct is None:
            classe = None
        elif pct < 5:
            classe = "Excelente"
        elif pct < 10:
            classe = "Bom"
        elif pct < 20:
            classe = "Regular"
        elif pct < 50:
            classe = "Ruim"
        else:
            classe = "Muito ruim"
        linhas_comp.append((int(row["_source_year"]), nome, int(den), int(br), int(ig), pct, classe))

df_gold_completude = spark.createDataFrame(
    linhas_comp,
    "ano int, variavel string, denominador bigint, em_branco bigint, ignorado bigint, "
    "pct_incompletude double, classificacao_romero_cunha string"
)

# COMMAND ----------

# DBTITLE 1,39.7 TCC – VALIDAÇÃO CONTRA NÚMEROS OFICIAIS
# ==============================================================================
# 39.7. VALIDAÇÃO EXTERNA
# ==============================================================================
# Preencha o arquivo  <volume>/validacao/numeros_oficiais.csv  com os números
# do Painel de Arboviroses do Ministério da Saúde e/ou boletins da SES-MG
# (MG, por ano epidemiológico e residência). Na primeira execução o pipeline
# cria o modelo com as linhas a preencher.
#
# Indicadores aceitos: casos_provaveis, casos_confirmados, obitos (óbitos
# CONFIRMADOS, como no painel), obitos_investigacao e incidencia_provaveis_100mil.
# Compare com a data de atualização do painel igual à coluna
# versao_fonte_last_modified de gold_dengue_annual. Anote a data_consulta: os números oficiais
# também mudam com o tempo (veja a análise de revisão, seção 39.3).
# ==============================================================================

VALIDACAO_DIR = os.path.join(VOLUME_PATH, "validacao")
VALIDACAO_CSV = os.path.join(VALIDACAO_DIR, "numeros_oficiais.csv")
INDICADORES_VALIDACAO = [
    "casos_provaveis", "casos_confirmados", "obitos", "obitos_investigacao",
    "incidencia_provaveis_100mil",
]
os.makedirs(VALIDACAO_DIR, exist_ok=True)

if not os.path.exists(VALIDACAO_CSV):
    with open(VALIDACAO_CSV, "w", encoding="utf-8", newline="") as f:
        w = _csv.writer(f, delimiter=";")
        w.writerow(["ano", "indicador", "valor_oficial", "fonte", "data_consulta"])
        for ano in anos_disponiveis:
            for ind in INDICADORES_VALIDACAO:
                w.writerow([ano, ind, "", "", ""])
    print(f"[TCC] Modelo de validação criado em: {VALIDACAO_CSV} – preencha os valores oficiais.")

linhas_oficiais = []
with open(VALIDACAO_CSV, encoding="utf-8-sig") as f:
    for row in _csv.DictReader(f, delimiter=";"):
        valor = str(row.get("valor_oficial") or "").strip().replace(" ", "")
        if "," in valor:  # formato brasileiro: 1.234,56
            valor = valor.replace(".", "").replace(",", ".")
        if not valor:
            continue
        try:
            linhas_oficiais.append((
                int(row["ano"]), row["indicador"].strip(), float(valor),
                (row.get("fonte") or "").strip(), (row.get("data_consulta") or "").strip()
            ))
        except Exception:
            print(f"[TCC] Linha ignorada no CSV de validação: {row}")

df_gold_validacao = None
if linhas_oficiais:
    oficiais = spark.createDataFrame(
        linhas_oficiais, "ano int, indicador string, valor_oficial double, fonte string, data_consulta string"
    )
    pipeline_longo = df_gold_annual.select(
        F.col("ano_analise").alias("ano"),
        F.explode(F.array(*[
            F.struct(F.lit(i).alias("indicador"), F.col(i).cast("double").alias("valor_pipeline"))
            for i in INDICADORES_VALIDACAO
        ])).alias("x")
    ).select("ano", "x.*")

    df_gold_validacao = (
        oficiais.join(pipeline_longo, ["ano", "indicador"], "left")
        .withColumn("diferenca_absoluta", F.round(F.col("valor_pipeline") - F.col("valor_oficial"), 2))
        .withColumn(
            "diferenca_pct",
            F.round((F.col("valor_pipeline") - F.col("valor_oficial")) / F.col("valor_oficial") * 100, 2)
        )
        .withColumn(
            "avaliacao",
            F.when(F.abs("diferenca_pct") <= 1, "Concordante (<=1%)")
            .when(F.abs("diferenca_pct") <= 5, "Pequena divergência (1-5%)")
            .otherwise("Divergência relevante (>5%)")
        )
        .withColumn("validado_em", F.current_timestamp())
        .orderBy("ano", "indicador")
    )
    print(f"[TCC] Validação: {len(linhas_oficiais)} valores oficiais comparados.")
else:
    print("[TCC] Nenhum valor oficial preenchido ainda; validação pulada.")

# COMMAND ----------

# DBTITLE 1,39.8 TESTES DE QUALIDADE AUTOMATIZADOS (data quality gate)
# ==============================================================================
# 39.8. TESTES DE QUALIDADE AUTOMATIZADOS
# ==============================================================================
# A cada execução, o pipeline testa a própria saída e registra o resultado em
# gold_dengue_testes_qualidade (por ano da fonte): percentual de registros que
# violam cada regra, o limite aceito e o status (APROVADO, ALERTA ou FALHA).
#   * FALHA  -> problema que invalida análises (ex.: volume do ano caiu mais de
#               5% em relação à execução anterior = download truncado).
#   * ALERTA -> problema de qualidade que deve ser mencionado nos resultados.
# O pipeline NÃO interrompe a execução: o resultado fica registrado e é mostrado
# no final do notebook. (Mude QUALIDADE_INTERROMPE para True para parar na falha.)
# ==============================================================================

QUALIDADE_INTERROMPE = False
COLUNAS_ESSENCIAIS = [
    "DT_NOTIFIC", "DT_SIN_PRI", "SEM_PRI", "ID_MN_RESI",
    "CLASSI_FIN", "EVOLUCAO", "HOSPITALIZ", "CS_SEXO", "NU_IDADE_N",
]
DOMINIO_CLASSIFICACAO = tuple(CFG_AGRAVO["dominio"])

print("[QUALIDADE] Executando testes automatizados...")

_dp = F.col("DT_DIGITA_Parsed") if "DT_DIGITA_Parsed" in gold_base_full.columns else F.lit(None).cast("date")
_dup = F.col("flag_duplicado_sinan") if "flag_duplicado_sinan" in gold_base_full.columns else F.lit(0)

_linhas_q = (
    gold_base_full
    .groupBy("_source_year")
    .agg(
        F.count("*").alias("n"),
        F.sum(F.col("ID_MN_RESI_CODIGO").isNull().cast("int")).alias("mun_residencia_nulo"),
        F.sum(F.col("DT_NOTIFIC_Parsed").isNull().cast("int")).alias("data_notificacao_invalida"),
        F.sum(F.col("SEM_PRI_Int").isNull().cast("int")).alias("semana_sintomas_invalida"),
        F.sum(
            (F.col("CLASSI_FIN_Int").isNotNull() & ~F.col("CLASSI_FIN_Int").isin(*DOMINIO_CLASSIFICACAO)).cast("int")
        ).alias("classificacao_fora_dominio"),
        F.sum((F.col("DT_SIN_PRI_Parsed") > F.col("DT_NOTIFIC_Parsed")).cast("int")).alias("sintomas_apos_notificacao"),
        F.sum(((F.col("idade_anos") < 0) | (F.col("idade_anos") > 120)).cast("int")).alias("idade_implausivel"),
        F.sum((_dp < F.col("DT_NOTIFIC_Parsed")).cast("int")).alias("digitacao_antes_notificacao"),
        F.sum(F.col("municipio_nome").isNull().cast("int")).alias("municipio_fora_dimensao_ibge"),
        F.sum(_dup.cast("int")).alias("duplicado_marcado_sinan"),
        F.sum(F.col("flag_descartado")).alias("n_descartados"),
        F.sum((F.col("flag_obito_evolucao_agravo") - F.col("flag_obito")).cast("int")).alias("obitos_nao_confirmados"),
    )
    .collect()
)

# (coluna, descrição, limite % aceito, gravidade se ultrapassar)
REGRAS_QUALIDADE = [
    ("mun_residencia_nulo", "Município de residência ausente", 1.0, "ALERTA"),
    ("data_notificacao_invalida", "Data de notificação ausente ou inválida", 1.0, "FALHA"),
    ("semana_sintomas_invalida", "Semana de primeiros sintomas ausente ou fora de 1-53", 1.0, "ALERTA"),
    ("classificacao_fora_dominio", f"Classificação final fora do domínio {set(DOMINIO_CLASSIFICACAO)}", 2.0, "ALERTA"),
    ("sintomas_apos_notificacao", "Início dos sintomas posterior à notificação", 1.0, "ALERTA"),
    ("idade_implausivel", "Idade negativa ou acima de 120 anos", 0.5, "ALERTA"),
    ("digitacao_antes_notificacao", "Data de digitação anterior à notificação", 1.0, "ALERTA"),
    ("municipio_fora_dimensao_ibge", "Município de residência fora da dimensão IBGE", 1.0, "FALHA"),
    ("duplicado_marcado_sinan", "Registros marcados como duplicados pelo SINAN (NDUPLIC_N=1)", 1.0, "ALERTA"),
]

linhas_testes = []
volume_atual = {}
for _r in _linhas_q:
    _ano, _n = int(_r["_source_year"]), int(_r["n"])
    volume_atual[_ano] = _n
    for _col, _desc, _lim, _grav in REGRAS_QUALIDADE:
        _viol = int(_r[_col] or 0)
        _pct = round(_viol / _n * 100, 3) if _n else None
        _status = "APROVADO" if (_pct is not None and _pct <= _lim) else _grav
        linhas_testes.append((RUN_ID, _ano, _col, _desc, _n, _viol, _pct, _lim, _status))
    # Sem nenhum descartado no arquivo, "total_notificacoes" é igual a "casos
    # prováveis" e NÃO representa todas as notificações do painel.
    _desc_n = int(_r["n_descartados"] or 0)
    linhas_testes.append((
        RUN_ID, _ano, "descartados_presentes",
        "Arquivo contém notificações descartadas (sem elas, total de notificações = casos prováveis)",
        _n, _desc_n, round(_desc_n / _n * 100, 3) if _n else None, 0.0,
        "APROVADO" if _desc_n > 0 else "ALERTA",
    ))
    # Óbitos pelo agravo em casos não confirmados: ficam fora de "obitos"
    _onc = int(_r["obitos_nao_confirmados"] or 0)
    linhas_testes.append((
        RUN_ID, _ano, "obitos_nao_confirmados",
        "Óbitos pelo agravo (EVOLUCAO 2) em casos não confirmados – fora da contagem de óbitos",
        _n, _onc, round(_onc / _n * 100, 3) if _n else None, 0.0,
        "APROVADO" if _onc == 0 else "ALERTA",
    ))

# Colunas essenciais presentes no arquivo (teste estrutural)
_faltando = [c for c in COLUNAS_ESSENCIAIS if c not in gold_base_full.columns]
linhas_testes.append((
    RUN_ID, 0, "colunas_essenciais", "Colunas essenciais do SINAN presentes: faltando "
    + (", ".join(_faltando) if _faltando else "nenhuma"),
    len(COLUNAS_ESSENCIAIS), len(_faltando),
    round(len(_faltando) / len(COLUNAS_ESSENCIAIS) * 100, 3), 0.0,
    "FALHA" if _faltando else "APROVADO",
))

# Variação de volume em relação à execução anterior (detecta download truncado)
if spark.catalog.tableExists(VOLUME_ANO_TABLE):
    _ultimo_run = (
        spark.table(VOLUME_ANO_TABLE)
        .filter(F.col("run_id") != RUN_ID)
        .orderBy(F.desc("executado_em"))
        .select("run_id").limit(1).collect()
    )
    if _ultimo_run:
        _ant = {
            int(r["ano_fonte"]): int(r["n_registros"])
            for r in spark.table(VOLUME_ANO_TABLE).filter(F.col("run_id") == _ultimo_run[0]["run_id"]).collect()
        }
        for _ano, _n in volume_atual.items():
            if _ano in _ant and _ant[_ano] > 0:
                _queda = round((_ant[_ano] - _n) / _ant[_ano] * 100, 3)
                linhas_testes.append((
                    RUN_ID, _ano, "queda_de_volume",
                    "Queda do número de registros em relação à execução anterior",
                    _n, max(_ant[_ano] - _n, 0), _queda, 5.0,
                    "APROVADO" if _queda <= 5.0 else "FALHA",
                ))

if not SOMENTE_GOLD:
    spark.createDataFrame(
        [(RUN_ID, a, n, datetime.now(timezone.utc)) for a, n in volume_atual.items()],
        "run_id string, ano_fonte int, n_registros long, executado_em timestamp"
    ).write.format("delta").mode("append").saveAsTable(VOLUME_ANO_TABLE)

df_gold_testes_qualidade = spark.createDataFrame(
    linhas_testes,
    "run_id string, ano_fonte int, teste string, descricao string, registros_testados long, "
    "violacoes long, pct_violacao double, limite_pct double, status string"
).orderBy("ano_fonte", "teste")

_n_falhas = sum(1 for l in linhas_testes if l[-1] == "FALHA")
_n_alertas = sum(1 for l in linhas_testes if l[-1] == "ALERTA")
print(f"[QUALIDADE] {len(linhas_testes)} testes: {_n_falhas} FALHA(S), {_n_alertas} ALERTA(S).")
for _l in linhas_testes:
    if _l[-1] != "APROVADO":
        print(f"[QUALIDADE]   {_l[-1]} | ano {_l[1]} | {_l[3]} | {_l[6]}% (limite {_l[7]}%)")
if _n_falhas and QUALIDADE_INTERROMPE:
    raise Exception(f"{_n_falhas} teste(s) de qualidade com FALHA; veja {GOLD_TESTES_QUALIDADE}.")

# Distribuição de CLASSI_FIN por arquivo anual: confere se a codificação
# assumida para o agravo (CFG_AGRAVO) é a que aparece de fato nos dados.
df_gold_dist_classificacao = (
    gold_base_full
    .groupBy("_source_year", "CLASSI_FIN_Int", "classificacao_nome")
    .agg(F.count("*").alias("registros"))
    .withColumn(
        "pct_no_ano",
        F.round(F.col("registros") / F.sum("registros").over(Window.partitionBy("_source_year")) * 100, 3)
    )
    .withColumn("conta_como_confirmado", F.col("CLASSI_FIN_Int").isin(*CFG_AGRAVO["confirmado"]))
    .withColumn("conta_como_provavel", F.col("CLASSI_FIN_Int").isNull() | ~F.col("CLASSI_FIN_Int").isin(*CODIGOS_NAO_PROVAVEIS))
    .withColumn("agravo", F.lit(AGRAVO))
    .orderBy("_source_year", "CLASSI_FIN_Int")
)

# COMMAND ----------

# DBTITLE 1,40. SALVAR TODAS AS TABELAS GOLD
# ==============================================================================
# 40. SALVAR TODAS AS TABELAS GOLD
# ==============================================================================

# As tabelas do canal e da revisão foram calculadas com o histórico completo;
# na saída ficam só os anos do período de análise.
df_gold_canal_uf = df_gold_canal_uf.filter(F.col("ano_epi") >= ANO_INICIO_ANALISE)
df_gold_canal_mun = df_gold_canal_mun.filter(F.col("ano_epi") >= ANO_INICIO_ANALISE)
df_gold_alertas_mun_ano = df_gold_alertas_mun_ano.filter(F.col("ano_epi") >= ANO_INICIO_ANALISE)
df_gold_revisao = df_gold_revisao.filter(F.col("ano_epi") >= ANO_INICIO_ANALISE)
df_gold_nowcast = df_gold_nowcast.filter(F.col("ano_epi") >= ANO_INICIO_ANALISE)
df_fatores_completude = df_fatores_completude.filter(F.col("ano_epi") >= ANO_INICIO_ANALISE)

gold_objects = [
    (df_gold_weekly, GOLD_WEEKLY),
    (df_gold_annual, GOLD_ANNUAL),
    (df_gold_municipal, GOLD_MUNICIPAL),
    (df_gold_municipal_weekly, GOLD_MUNICIPAL_WEEKLY),
    (df_gold_demographic, GOLD_DEMOGRAPHIC),
    (df_gold_sexo_summary, GOLD_SEXO_SUMMARY),
    (df_gold_sexo_anual, GOLD_SEXO_ANUAL),
    (df_gold_sexo_faixa, GOLD_SEXO_FAIXA),
    (df_gold_severity, GOLD_SEVERITY),
    (df_gold_hospitalization, GOLD_HOSPITALIZATION),
    (df_gold_monthly, GOLD_MONTHLY),
    (df_gold_comparison, GOLD_COMPARISON),
    (df_gold_alertas, GOLD_ALERTAS),
    (df_gold_indicators, GOLD_INDICATORS),
    (df_gold_quality, GOLD_QUALITY),
    (df_gold_atraso, GOLD_ATRASO),
    (df_gold_atraso_semanal, GOLD_ATRASO_SEMANAL),
    (df_gold_revisao, GOLD_REVISAO),
    (df_gold_revisao_resumo, GOLD_REVISAO_RESUMO),
    (df_gold_canal_uf, GOLD_CANAL_UF),
    (df_gold_canal_mun, GOLD_CANAL_MUN),
    (df_gold_alertas_mun_ano, GOLD_ALERTAS_MUN_ANO),
    (df_gold_avaliacao_alertas, GOLD_AVALIACAO_ALERTAS),
    (df_gold_alertas_rt, GOLD_ALERTAS_RT),
    (df_gold_nowcast, GOLD_NOWCAST),
    (df_gold_nowcast_resumo, GOLD_NOWCAST_RESUMO),
    (df_fatores_completude, GOLD_FATORES_COMPLETUDE),
    (df_gold_sintomas, GOLD_SINTOMAS),
    (df_gold_perfil, GOLD_PERFIL),
    (df_gold_laboratorio, GOLD_LABORATORIO),
    (df_gold_autoctonia, GOLD_AUTOCTONIA),
    (df_gold_tempos, GOLD_TEMPOS),
    (df_gold_gravidade_sinais, GOLD_GRAVIDADE_SINAIS),
    (df_gold_cubo_semanal, GOLD_CUBO_SEMANAL),
    (df_gold_regional, GOLD_REGIONAL),
    (df_gold_incidencia, GOLD_INCIDENCIA),
    (df_gold_demografico_semanal, GOLD_DEMOGRAFICO_SEMANAL),
    (df_gold_clinico_semanal, GOLD_CLINICO_SEMANAL),
    (df_gold_hospitalizacao_semanal, GOLD_HOSPITALIZACAO_SEMANAL),
    (df_gold_fatores_risco, GOLD_FATORES_RISCO),
    (df_gold_testes_qualidade, GOLD_TESTES_QUALIDADE),
    (df_gold_completude, GOLD_COMPLETUDE),
    (df_gold_dist_classificacao, GOLD_DIST_CLASSIFICACAO),
]

if df_gold_validacao is not None:
    gold_objects.append((df_gold_validacao, GOLD_VALIDACAO))


for dataframe, table_name in gold_objects:

    print(
        f"[GOLD] Salvando {table_name}..."
    )

    (
        dataframe
        .write
        .format("delta")
        .mode("overwrite")
        .option(
            "overwriteSchema",
            "true"
        )
        .saveAsTable(table_name)
    )

# COMMAND ----------

# DBTITLE 1,40b. VIEWS PARA O PAINEL (Databricks AI/BI)
# ==============================================================================
# 40b. VIEWS DO PAINEL
# ==============================================================================
# O painel ao vivo é um dashboard AI/BI do Databricks. Ele lê estas views, que
# ficam sempre atualizadas: quando o pipeline regrava as tabelas Gold, o painel
# mostra os dados novos na próxima abertura ou atualização, sem exportar CSV.
# As views só renomeiam, juntam o nome do município e a população; nenhuma conta
# nova é feita aqui.
# ==============================================================================

_P = f"{CATALOG}.{SCHEMA}"
VIEWS_PAINEL = {
    "vw_painel_cubo": f"""
        SELECT c.ano_analise AS ano, c.semana, CAST(c.municipio_codigo AS STRING) AS municipio_codigo,
               COALESCE(d.municipio_nome, CAST(c.municipio_codigo AS STRING)) AS municipio,
               c.sexo_nome AS sexo, c.classificacao_nome AS classificacao,
               c.notificacoes, c.casos_provaveis, c.obitos,
               c.obitos_investigacao, c.hospitalizados
        FROM {GOLD_CUBO_SEMANAL} c
        LEFT JOIN (
            SELECT municipio_codigo_6, MAX(municipio_nome) AS municipio_nome
            FROM {_P}.dim_municipio_populacao GROUP BY municipio_codigo_6
        ) d ON d.municipio_codigo_6 = CAST(c.municipio_codigo AS STRING)
    """,
    "vw_painel_demografico": f"""
        SELECT ano_analise AS ano, semana, sexo_nome AS sexo, faixa_etaria,
               raca_nome AS raca_cor, casos_provaveis, obitos,
               obitos_investigacao, hospitalizados
        FROM {GOLD_DEMOGRAFICO_SEMANAL}
    """,
    "vw_painel_clinico": f"""
        SELECT ano_analise AS ano, semana, grupo, item, n_informado, n_presente,
               pct_presente
        FROM {GOLD_CLINICO_SEMANAL}
    """,
    "vw_painel_incidencia": f"""
        SELECT nivel, ano_analise AS ano, semana, codigo, nome, casos_provaveis,
               populacao, coef_incidencia_100mil, ic95_inf, ic95_sup, base_populacao
        FROM {GOLD_INCIDENCIA}
    """,
    "vw_painel_anual": f"""
        SELECT ano_analise AS ano, SUM(casos_provaveis) AS casos_provaveis,
               SUM(obitos) AS obitos, SUM(obitos_investigacao) AS obitos_investigacao,
               SUM(hospitalizados) AS hospitalizados
        FROM {GOLD_CUBO_SEMANAL} GROUP BY ano_analise
    """,
}

for _nome_view, _sql_view in VIEWS_PAINEL.items():
    try:
        spark.sql(f"CREATE OR REPLACE VIEW {_P}.{_nome_view} AS {_sql_view}")
        print(f"[PAINEL] View atualizada: {_P}.{_nome_view}")
    except Exception as e:
        print(f"[PAINEL][WARN] {_nome_view}: {str(e)[:200]}")

# COMMAND ----------

# DBTITLE 1,Registrar métrica do cálculo da Gold e iniciar cronômetro da manutenção
# gold_calculo = da seção 26 até gravar todas as tabelas Gold e as views.
# Por avaliação preguiçosa do Spark, o trabalho real acontece nas ações
# (collect, count, write), todas dentro deste intervalo.
registrar_metrica(RUN_ID, "gold_calculo", time.perf_counter() - t_start_gold,
                  registros_processados=registros_silver)
t_start_manutencao = time.perf_counter()

# COMMAND ----------

# DBTITLE 1,41. OTIMIZAÇÃO
# ==============================================================================
# 41. OTIMIZAÇÃO
# ==============================================================================

print("[OPTIMIZE] Otimizando tabelas...")

gold_tables = [
    GOLD_WEEKLY,
    GOLD_ANNUAL,
    GOLD_MUNICIPAL,
    GOLD_MUNICIPAL_WEEKLY,
    GOLD_DEMOGRAPHIC,
    GOLD_SEXO_SUMMARY,
    GOLD_SEXO_ANUAL,
    GOLD_SEXO_FAIXA,
    GOLD_SEVERITY,
    GOLD_HOSPITALIZATION,
    GOLD_MONTHLY,
    GOLD_COMPARISON,
    GOLD_ALERTAS,
    GOLD_INDICATORS,
    GOLD_QUALITY,
    POPULATION_TABLE,
    POPULATION_SEXO_TABLE,
    GOLD_SNAPSHOT,
    GOLD_CANAL_MUN,
    GOLD_ALERTAS_MUN_ANO,
    GOLD_SINTOMAS,
    GOLD_NOWCAST,
]

for table_name in gold_tables:

    try:

        spark.sql(
            f"OPTIMIZE {table_name}"
        )

        print(
            f"[OPTIMIZE] OK: {table_name}"
        )

    except Exception as e:

        print(
            f"[WARN] OPTIMIZE não executado "
            f"em {table_name}: {str(e)}"
        )

# COMMAND ----------

# DBTITLE 1,41b. LINHAGEM E RASTREABILIDADE DOS DADOS
# ==============================================================================
# 41b. LINHAGEM: de qual versão da fonte e com quais parâmetros cada tabela saiu
# ==============================================================================
# Para cada tabela Gold gravada nesta execução registra: versão Delta, número de
# linhas, hash da fonte (assinatura dos SHA-256 dos arquivos do SINAN), versão do
# pipeline e parâmetros. Também grava essas informações como propriedades da
# própria tabela (TBLPROPERTIES), visíveis no Catalog Explorer. Assim, qualquer
# número do artigo pode ser rastreado até a versão exata da fonte que o gerou.
# ==============================================================================

import json as _json

_parametros_run = _json.dumps({
    "periodo_analise": [ANO_INICIO_ANALISE, END_YEAR],
    "anos_fonte": [int(a) for a, _ in downloaded_paths],
    "semanas_consecutivas_alerta": SEMANAS_CONSECUTIVAS_ALERTA,
    "anos_excluidos_canal": ANOS_EXCLUIDOS_CANAL,
    "janela_anos_canal": JANELA_ANOS_CANAL,
    "min_anos_historico": MIN_ANOS_HISTORICO,
    "defasagens_informacao": DEFASAGENS_INFORMACAO,
    "limiares_sensibilidade": LIMIARES_SENSIBILIDADE,
    "data_disponibilidade": DATA_DISPONIBILIDADE,
    "remover_duplicados_sinan": REMOVER_DUPLICADOS_SINAN,
    "excluir_chikungunya": EXCLUIR_CHIKUNGUNYA,
    "modo_execucao": "somente_gold" if SOMENTE_GOLD else "completo",
    "agravo": AGRAVO,
    "uf": UF_SIGLA,
    "schema": SCHEMA,
    "experimento": EXPERIMENTO or None,
    "configuracao": CONFIGURACAO or None,
    "notebook_version": NOTEBOOK_VERSION,
}, ensure_ascii=False)

_linhas_linhagem = []
for _df, _tabela in gold_objects:
    try:
        _versao = spark.sql(f"DESCRIBE HISTORY {_tabela} LIMIT 1").collect()[0]["version"]
        _linhas = spark.table(_tabela).count()
        spark.sql(
            f"ALTER TABLE {_tabela} SET TBLPROPERTIES ("
            f"'pipeline.run_id' = '{RUN_ID}', "
            f"'pipeline.versao' = '{PIPELINE_VERSION}', "
            f"'pipeline.assinatura_fonte' = '{assinatura_fonte}')"
        )
        _linhas_linhagem.append((
            RUN_ID, _tabela, int(_linhas), int(_versao), PIPELINE_VERSION,
            assinatura_fonte, _parametros_run, datetime.now(timezone.utc)
        ))
    except Exception as e:
        print(f"[LINHAGEM][WARN] {_tabela}: {str(e)[:120]}")

if _linhas_linhagem:
    (
        spark.createDataFrame(
            _linhas_linhagem,
            "run_id string, tabela string, linhas long, versao_delta long, pipeline_version string, "
            "assinatura_fonte string, parametros string, executado_em timestamp"
        )
        .write.format("delta").mode("append").option("mergeSchema", "true")
        .saveAsTable(GOLD_LINHAGEM)
    )
    print(f"[LINHAGEM] {len(_linhas_linhagem)} tabelas registradas em {GOLD_LINHAGEM}.")

# COMMAND ----------

# DBTITLE 1,42. VALIDAÇÃO
# ==============================================================================
# 42. VALIDAÇÃO
# ==============================================================================

print("\n")
print("=" * 90)
print("VALIDAÇÃO FINAL DA GOLD")
print("=" * 90)

for dataframe, table_name in gold_objects:

    try:

        count = (
            spark.table(table_name)
            .count()
        )

        print(
            f"{table_name:<75} "
            f"{count:>12,} registros"
        )

    except Exception as e:

        print(
            f"{table_name:<75} ERRO: {e}"
        )


print("\n")
print("Indicadores gerais:")
display(
    spark.table(GOLD_INDICATORS)
)

print("\n")
print(f"Casos por sexo ({START_YEAR}-{END_YEAR}):")
display(
    spark.table(GOLD_SEXO_SUMMARY)
)

print("\n")
print("Evolução anual por sexo:")
display(
    spark.table(GOLD_SEXO_ANUAL)
    .orderBy(
        F.desc("ano_analise"),
        "sexo_nome"
    )
)

print("\n")
print("Top 20 municípios por casos confirmados:")
display(
    spark.table(GOLD_MUNICIPAL)
    .orderBy(
        F.desc("casos_confirmados")
    )
    .limit(20)
)

print("\n")
print("Últimas semanas:")
display(
    spark.table(GOLD_WEEKLY)
    .orderBy(
        F.desc("ano_analise"),
        F.desc("SEM_PRI_Int")
    )
    .limit(20)
)

print("\n")
print("Alertas:")
display(
    spark.table(GOLD_ALERTAS)
    .orderBy(
        F.desc("ano_analise"),
        F.desc("casos_confirmados")
    )
    .limit(50)
)

print("\n")
print("=" * 90)
print("PIPELINE CONCLUÍDO COM GOLD DEFINITIVA")
print("=" * 90)
print(f"Execução: {RUN_ID}")
print(f"Tempo total: {time.perf_counter() - RUN_START:.2f} segundos")
print("=" * 90)

# COMMAND ----------

# DBTITLE 1,Registrar métrica da manutenção (OPTIMIZE, linhagem, validação)
registrar_metrica(RUN_ID, "gold_manutencao", time.perf_counter() - t_start_manutencao)

# COMMAND ----------

# DBTITLE 1,BENCHMARK DE GRANULARIDADE (UF/município x ano/semana/dia)
# ==============================================================================
# BENCHMARK DE GRANULARIDADE (pedido dos revisores: custo por ano, por dia, por
# estado e por município)
# ==============================================================================
# Mede quanto custa produzir a contagem de casos prováveis e a incidência por
# 100 mil habitantes em seis níveis de agregação, a partir da Silver:
#   uf_ano, uf_semana, uf_dia, municipio_ano, municipio_semana, municipio_dia
# Cada nível é calculado REPETICOES_BENCHMARK vezes (mais 1 aquecimento
# descartado), em ordem sorteada a cada rodada para não favorecer nenhum nível.
# A gravação usa o formato "noop": o Spark calcula tudo, mas não escreve em
# disco, então o tempo medido é só o da agregação.
# Resultados em arboviroses_metricas.benchmark_granularidade.
# ==============================================================================

import random as _random

if not BENCHMARK_GRANULARIDADE:
    print("[BENCHMARK] Desligado (widget benchmark_granularidade = nao).")
else:
    _pop_mun = (
        spark.table(POPULATION_TABLE)
        .select(
            F.col("municipio_codigo_6").alias("_mun"),
            F.col("ano_populacao").alias("_ano"),
            F.col("populacao").alias("_pop"),
        )
    )
    _pop_uf = pop_mg_ano.select(F.col("_ano_pop").alias("_ano"), F.col("populacao_mg").alias("_pop"))

    _base_bench = gold_base.select(
        "ID_MN_RESI_CODIGO", "ano_analise", "SEM_PRI_Int", "DT_SIN_PRI_Parsed",
        "flag_caso_provavel", "flag_confirmado", "flag_obito", "flag_hospitalizado",
    )
    _n_entrada = _base_bench.count()

    _NIVEIS = {
        "uf_ano": (["ano_analise"], "uf"),
        "uf_semana": (["ano_analise", "SEM_PRI_Int"], "uf"),
        "uf_dia": (["DT_SIN_PRI_Parsed"], "uf"),
        "municipio_ano": (["ID_MN_RESI_CODIGO", "ano_analise"], "mun"),
        "municipio_semana": (["ID_MN_RESI_CODIGO", "ano_analise", "SEM_PRI_Int"], "mun"),
        "municipio_dia": (["ID_MN_RESI_CODIGO", "DT_SIN_PRI_Parsed"], "mun"),
    }

    def _consulta_nivel(nivel):
        chaves, territorio = _NIVEIS[nivel]
        agg = _base_bench.groupBy(*chaves).agg(
            F.sum("flag_caso_provavel").alias("casos_provaveis"),
            F.sum("flag_confirmado").alias("casos_confirmados"),
            F.sum("flag_obito").alias("obitos"),
            F.sum("flag_hospitalizado").alias("hospitalizados"),
        )
        # ano da população: ano epidemiológico, ou o ano da data no nível diário
        ano_ref = F.year("DT_SIN_PRI_Parsed") if "DT_SIN_PRI_Parsed" in chaves else F.col("ano_analise")
        agg = agg.withColumn("_ano_ref", ano_ref)
        if territorio == "mun":
            agg = agg.join(
                _pop_mun,
                (F.col("ID_MN_RESI_CODIGO") == F.col("_mun")) & (F.col("_ano_ref") == F.col("_ano")),
                "left",
            )
        else:
            agg = agg.join(_pop_uf, F.col("_ano_ref") == F.col("_ano"), "left")
        return agg.withColumn(
            "incidencia_100mil",
            F.when(F.col("_pop") > 0, F.col("casos_provaveis") / F.col("_pop") * 100000),
        )

    _linhas_bench = []
    _linhas_saida = {}
    _rng = _random.Random(20261023)
    for _rodada in range(REPETICOES_BENCHMARK + 1):  # rodada 0 = aquecimento
        _ordem = list(_NIVEIS)
        _rng.shuffle(_ordem)
        for _nivel in _ordem:
            _df = _consulta_nivel(_nivel)
            _t0 = time.perf_counter()
            try:
                _df.write.format("noop").mode("overwrite").save()
            except Exception:
                # ambiente sem o formato noop: força o cálculo com uma soma total
                _df.agg(F.sum("casos_provaveis"), F.sum("incidencia_100mil")).collect()
            _dur = time.perf_counter() - _t0
            if _nivel not in _linhas_saida:
                _linhas_saida[_nivel] = _df.count()  # fora do cronômetro
            _linhas_bench.append((
                RUN_ID, AGRAVO, UF_SIGLA, SCHEMA, EXPERIMENTO or None, _nivel,
                _rodada, _rodada == 0, float(_dur), int(_linhas_saida[_nivel]),
                int(_n_entrada), datetime.now(timezone.utc), AMBIENTE,
            ))
            print(f"[BENCHMARK] rodada {_rodada} | {_nivel:<17} {_dur:7.3f}s "
                  f"| {_linhas_saida[_nivel]:,} linhas")

    (
        spark.createDataFrame(
            _linhas_bench,
            "run_id string, agravo string, uf string, schema_analise string, "
            "experimento string, nivel string, repeticao_interna int, aquecimento boolean, "
            "duracao_segundos double, linhas_saida long, registros_entrada long, "
            "executado_em timestamp, ambiente string"
        )
        .write.format("delta").mode("append").option("mergeSchema", "true")
        .saveAsTable(BENCH_TABLE)
    )
    display(
        spark.table(BENCH_TABLE)
        .filter((F.col("run_id") == RUN_ID) & ~F.col("aquecimento"))
        .groupBy("nivel", "linhas_saida")
        .agg(
            F.count("*").alias("n"),
            F.round(F.avg("duracao_segundos"), 3).alias("media_s"),
            F.round(F.stddev("duracao_segundos"), 3).alias("dp_s"),
            F.round(F.percentile_approx("duracao_segundos", 0.5), 3).alias("mediana_s"),
        )
        .orderBy("mediana_s")
    )

# COMMAND ----------

# DBTITLE 1,Visualização - Gold Semanal
display(spark.table(GOLD_WEEKLY))

# COMMAND ----------

# DBTITLE 1,Tabela - Casos prováveis por ano (agravo e UF dos widgets)
# Caso provável = notificado e NÃO descartado (códigos em CFG_AGRAVO), por ano
# epidemiológico de início dos sintomas, residentes na UF do widget.
_cols = spark.table(GOLD_ANNUAL).columns
_sel = [c for c in [
    "ano_analise", "total_notificacoes", "casos_provaveis", "casos_confirmados",
    "obitos", "incidencia_provaveis_100mil"
] if c in _cols]
tabela_provaveis_ano = spark.table(GOLD_ANNUAL).select(*_sel).orderBy("ano_analise")
display(tabela_provaveis_ano)
print(
    f"Ano corrente ({END_YEAR}) é PARCIAL: contém só as semanas já notificadas "
    "até a data da última atualização da fonte."
)

# COMMAND ----------

# DBTITLE 1,Visualização - Gold Anual
display(spark.table(GOLD_ANNUAL))

# COMMAND ----------

# DBTITLE 1,Visualização - Gold Municipal
display(spark.table(GOLD_MUNICIPAL))

# COMMAND ----------

# DBTITLE 1,Visualização - Gold Sexo (resumo, anual, faixa etária)
display(spark.table(GOLD_SEXO_SUMMARY))
display(spark.table(GOLD_SEXO_ANUAL).orderBy("ano_analise", "sexo_nome"))
display(spark.table(GOLD_SEXO_FAIXA).orderBy("faixa_etaria", "sexo_nome"))

# COMMAND ----------

# DBTITLE 1,Contagem de registros por camada
print("Bronze:", spark.table(BRONZE_TABLE).count())
print("Silver:", spark.table(SILVER_TABLE).count())
print("Gold semanal:", spark.table(GOLD_WEEKLY).count())
print("Gold anual:", spark.table(GOLD_ANNUAL).count())
print("Gold municipal:", spark.table(GOLD_MUNICIPAL).count())
print("Gold sexo (resumo):", spark.table(GOLD_SEXO_SUMMARY).count())

# COMMAND ----------

# DBTITLE 1,Métricas reais desta execução (tempo por camada)
# As durações abaixo são reais, medidas com time.perf_counter() durante o
# processamento de cada camada (ver células "Registrar métrica real da
# camada ..." acima) e gravadas na tabela pipeline_metrics.

metricas_desta_execucao = (
    spark.table(METRICS_TABLE)
    .filter(F.col("run_id") == RUN_ID)
    .orderBy("executado_em")
)

display(metricas_desta_execucao)

tempo_total_camadas = (
    metricas_desta_execucao
    .agg(F.sum("duracao_segundos"))
    .collect()[0][0]
) or 0.0

print(f"[MÉTRICA] Execução: {RUN_ID}")
print(f"[MÉTRICA] Soma das camadas medidas: {tempo_total_camadas:.2f}s")
print(f"[MÉTRICA] Tempo Total (RUN_START, inclui verificação de fontes): {time.perf_counter() - RUN_START:.2f}s")

# COMMAND ----------

# DBTITLE 1,Informações do ambiente de execução
import os

# 1. Versão do Spark (Sempre disponível nativamente)
spark_version = spark.version

# 2. Captura segura das tags e metadados do ambiente
try:
    dbr_version = spark.conf.get("spark.databricks.clusterUsageTags.sparkVersion")
except Exception:
    dbr_version = os.getenv("DATABRICKS_RUNTIME_VERSION", "Databricks Runtime (Standard)")

try:
    node_type = spark.conf.get("spark.databricks.clusterUsageTags.nodeTypeId")
except Exception:
    node_type = "Não aplicável / Serverless"

try:
    num_workers = spark.conf.get("spark.databricks.clusterUsageTags.clusterWorkers")
except Exception:
    num_workers = "Dinâmico / Auto-scaling"

print(f"Versão do Spark: {spark_version}")
print(f"Databricks Runtime (DBR): {dbr_version}")
print(f"Tipo de Máquina (Node Type): {node_type}")
print(f"Nº de Workers: {num_workers}")

# COMMAND ----------

# DBTITLE 1,Resultados para o TCC
print("1) Validação contra números oficiais")
if spark.catalog.tableExists(GOLD_VALIDACAO):
    display(spark.table(GOLD_VALIDACAO))
else:
    print(f"   Preencha {VALIDACAO_CSV} e rode novamente.")

print("2a) Atraso de notificação por ano")
display(spark.table(GOLD_ATRASO))

print("2b) Revisão dos dados: % do valor final conhecido por idade da semana")
display(spark.table(GOLD_REVISAO_RESUMO))

print("3a) Canal endêmico estadual")
display(spark.table(GOLD_CANAL_UF).orderBy("ano_epi", "semana_epi"))

print("3b) Avaliação das regras de alerta")
display(spark.table(GOLD_AVALIACAO_ALERTAS))

print("3c) Alertas em tempo real: desempenho por defasagem de informação e limiar")
display(spark.table(GOLD_ALERTAS_RT))

print("3d) Nowcast estadual: erro do dado bruto x dado corrigido, por defasagem")
display(spark.table(GOLD_NOWCAST_RESUMO))

print("3e) Testes de qualidade automatizados (somente o que não foi aprovado)")
display(spark.table(GOLD_TESTES_QUALIDADE).filter(F.col("status") != "APROVADO"))

print("3f) Perfil clínico: sintomas mais frequentes (todos os anos, todas as idades)")
display(
    spark.table(GOLD_SINTOMAS)
    .filter(F.col("faixa_etaria") == "Todas")
    .groupBy("sintoma")
    .agg(F.sum("n_presente").alias("n_presente"), F.sum("n_informado").alias("n_informado"))
    .withColumn("pct_presente", F.round(F.col("n_presente") / F.col("n_informado") * 100, 2))
    .orderBy(F.desc("pct_presente"))
)

print("3g) Fatores de risco (risco relativo bruto, todos os anos)")
display(
    spark.table(GOLD_FATORES_RISCO).filter(F.col("ano") == "Todos")
    .orderBy("desfecho", F.desc("risco_relativo"))
)

print("4) Completude das variáveis (Romero & Cunha, 2006)")
display(spark.table(GOLD_COMPLETUDE).orderBy("variavel", "ano"))

print("5) Custo do processamento: incremental x completo")
display(
    spark.table(METRICS_TABLE)
    .filter(
        (F.col("schema_analise") == SCHEMA)
        & F.col("modo_execucao").isin("completo", "incremental")
        & ~F.coalesce(F.col("aquecimento"), F.lit(False))
    )
    .groupBy("camada", "modo_execucao")
    .agg(
        F.count("*").alias("execucoes"),
        F.round(F.avg("duracao_segundos"), 2).alias("duracao_media_s"),
        F.round(F.avg("n_anos_processados"), 2).alias("anos_processados_medio"),
    )
    .orderBy("camada", "modo_execucao")
)

# COMMAND ----------

# DBTITLE 1,EXPORTAR RESULTADOS DA RODADA (CSV para o artigo)
# ==============================================================================
# EXPORTAR RESULTADOS DA RODADA
# ==============================================================================
# As tabelas Gold são sobrescritas a cada execução. Para comparar rodadas
# (1, 2 e 3 semanas consecutivas; com e sem anos epidêmicos), esta célula
# salva uma cópia das tabelas de resultado em CSV, numa pasta por rodada:
#   /Volumes/<catalogo>/dengue_mg/raw/exportacoes/<rotulo_execucao>/
# Use um "rotulo_execucao" diferente em cada rodada (ex.: base, cons1, cons3,
# sem_epidemicos). Os CSV abrem direto no Excel e servem para montar as
# tabelas e figuras do artigo. Baixe-os pelo Catalog Explorer (Volumes).
# ==============================================================================

import json

if not EXPORTAR_CSV:
    print("[EXPORT] Desligado (widget exportar_csv = nao): nada foi exportado.")
else:
    EXPORT_DIR = os.path.join(VOLUME_PATH, "exportacoes", ROTULO_EXECUCAO)
    os.makedirs(EXPORT_DIR, exist_ok=True)

    tabelas_export = {
        "avaliacao_alertas": GOLD_AVALIACAO_ALERTAS,
        "alertas_tempo_real": GOLD_ALERTAS_RT,
        "nowcast_estado": GOLD_NOWCAST,
        "nowcast_resumo": GOLD_NOWCAST_RESUMO,
        "fatores_completude": GOLD_FATORES_COMPLETUDE,
        "sintomas": GOLD_SINTOMAS,
        "perfil": GOLD_PERFIL,
        "laboratorio": GOLD_LABORATORIO,
        "autoctonia": GOLD_AUTOCTONIA,
        "tempos": GOLD_TEMPOS,
        "gravidade_sinais": GOLD_GRAVIDADE_SINAIS,
        "cubo_semanal": GOLD_CUBO_SEMANAL,
        "regional": GOLD_REGIONAL,
        "incidencia": GOLD_INCIDENCIA,
        "demografico_semanal": GOLD_DEMOGRAFICO_SEMANAL,
        "clinico_semanal": GOLD_CLINICO_SEMANAL,
        "hospitalizacao_semanal": GOLD_HOSPITALIZACAO_SEMANAL,
        "municipal_semanal": GOLD_MUNICIPAL_WEEKLY,
        "fatores_risco": GOLD_FATORES_RISCO,
        "testes_qualidade": GOLD_TESTES_QUALIDADE,
        "linhagem": GOLD_LINHAGEM,
        "distribuicao_classificacao": GOLD_DIST_CLASSIFICACAO,
        "canal_endemico_uf": GOLD_CANAL_UF,
        "atraso_notificacao": GOLD_ATRASO,
        "completude": GOLD_COMPLETUDE,
        "revisao_resumo": GOLD_REVISAO_RESUMO,
        "anual": GOLD_ANNUAL,
        "municipal": GOLD_MUNICIPAL,
        "validacao_oficial": GOLD_VALIDACAO,
    }

    exportados = []
    for nome, tabela in tabelas_export.items():
        try:
            if not spark.catalog.tableExists(tabela):
                print(f"[EXPORT] {nome}: tabela inexistente, pulada.")
                continue
            _n_total = spark.table(tabela).count()
            pdf = spark.table(tabela).limit(2000000).toPandas()
            if _n_total > len(pdf):
                print(f"[EXPORT][WARN] {nome}: exportadas {len(pdf):,} de {_n_total:,} linhas.")
            pdf.insert(0, "rotulo_execucao", ROTULO_EXECUCAO)
            caminho = os.path.join(EXPORT_DIR, f"{nome}.csv")
            pdf.to_csv(caminho, index=False, encoding="utf-8-sig")
            exportados.append((nome, len(pdf)))
            print(f"[EXPORT] {nome}: {len(pdf):,} linhas -> {caminho}")
        except Exception as e:
            print(f"[EXPORT][WARN] {nome}: {str(e)[:150]}")

    # Microdados tratados (um registro por notificação, todos os campos decodificados,
    # sem nome nem endereço: o SINAN aberto já não traz identificação pessoal).
    # Parquet, particionado por ano. Ligue o widget "exportar_microdados".
    if EXPORTAR_MICRODADOS:
        try:
            _dir_micro = os.path.join(EXPORT_DIR, "microdados_parquet")
            _cols_micro = [
                c for c in gold_base.columns
                if not c.startswith("_")
                and c not in ("NU_IDADE_N",)  # bruto; idade_anos já está decodificada
            ]
            (
                gold_base.select(*_cols_micro)
                .write.mode("overwrite").partitionBy("ano_analise")
                .parquet(_dir_micro)
            )
            print(f"[EXPORT] microdados: {len(_cols_micro)} colunas -> {_dir_micro}")
        except Exception as e:
            print(f"[EXPORT][WARN] microdados: {str(e)[:200]}")
    else:
        print("[EXPORT] Microdados não exportados (widget exportar_microdados = nao).")

    parametros = {
        "rotulo_execucao": ROTULO_EXECUCAO,
        "run_id": RUN_ID,
        "pipeline_version": PIPELINE_VERSION,
        "modo_execucao": "somente_gold" if SOMENTE_GOLD else "completo",
        "anos_fonte": [int(a) for a, _ in downloaded_paths],
        "periodo_analise": [ANO_INICIO_ANALISE, END_YEAR],
        "semanas_consecutivas_alerta": SEMANAS_CONSECUTIVAS_ALERTA,
        "anos_excluidos_canal": ANOS_EXCLUIDOS_CANAL,
        "janela_anos_canal": JANELA_ANOS_CANAL,
        "min_anos_historico": MIN_ANOS_HISTORICO,
        "limiar_alta_incidencia": LIMIAR_ALTA_INCIDENCIA,
        "limiares_sensibilidade": LIMIARES_SENSIBILIDADE,
        "defasagens_informacao": DEFASAGENS_INFORMACAO,
        "data_disponibilidade": DATA_DISPONIBILIDADE,
        "remover_duplicados_sinan": REMOVER_DUPLICADOS_SINAN,
        "excluir_chikungunya": EXCLUIR_CHIKUNGUNYA,
        "exportar_microdados": EXPORTAR_MICRODADOS,
        "nowcast_min_casos": NOWCAST_MIN_CASOS,
        "agravo": AGRAVO,
        "uf": UF_SIGLA,
        "schema": SCHEMA,
        "ano_inicio_fonte": START_YEAR,
        "codigos_confirmado": list(CFG_AGRAVO["confirmado"]),
        "codigos_nao_provavel": list(CODIGOS_NAO_PROVAVEIS),
        "notebook_version": NOTEBOOK_VERSION,
        "executado_em_utc": datetime.now(timezone.utc).isoformat(),
    }
    with open(os.path.join(EXPORT_DIR, "parametros.json"), "w", encoding="utf-8") as f:
        json.dump(parametros, f, ensure_ascii=False, indent=2)

    print(f"\n[EXPORT] Rodada '{ROTULO_EXECUCAO}' salva em: {EXPORT_DIR}")
    print(f"[EXPORT] Tabelas exportadas: {len(exportados)}")

# COMMAND ----------

# DBTITLE 1,Saída do notebook (lida pelo 02_executar_experimentos)
import json as _json_saida

dbutils.notebook.exit(_json_saida.dumps({
    "status": "OK",
    "run_id": RUN_ID,
    "schema": SCHEMA,
    "agravo": AGRAVO,
    "uf": UF_SIGLA,
    "tempo_total_s": round(time.perf_counter() - RUN_START, 2),
    "fontes": {str(a): st for a, st in source_status},
}))