# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Sobre este notebook
# ==============================================================================
# 03 – ANÁLISE ESTATÍSTICA PARA O ARTIGO
# ==============================================================================
# Lê as tabelas geradas pelo pipeline (01) e pelos experimentos (02) e produz,
# em CSV (tabelas) e PNG/PDF (figuras), tudo o que os revisores pediram:
#
#   A. Custo computacional com repetições: média, DP, mediana, IQR, mínimo,
#      máximo, CV, IC 95% (t e bootstrap) por camada e configuração;
#      Kruskal-Wallis + Mann-Whitney com correção de Holm + delta de Cliff.
#   B. Escalabilidade: tempo x número de registros (anos e UFs), regressão linear
#      e elasticidade log-log com IC 95%.
#   C. Granularidade: custo de agregar por UF/município x ano/semana/dia
#      (teste de Friedman, pareado por rodada).
#   D. Regras de alerta: sensibilidade, especificidade, VPP e F1 com IC 95% de
#      Wilson e bootstrap por conglomerado (município), por limiar e por ano;
#      McNemar exato entre regras.
#   E. Nowcasting: erro do dado bruto x corrigido, Wilcoxon pareado e r de
#      correlação rank-bisserial.
#   F. Análise de sensibilidade: comparação das rodadas exportadas.
#   G. Comparação entre dengue, chikungunya e zika: incidência anual com IC,
#      sazonalidade, correlação das séries semanais, perfil sexo x faixa etária
#      (qui-quadrado e V de Cramér).
#   H. Heatmap município x semana e mapa coroplético de incidência.
#   I. Recursos computacionais: speedup e eficiência por tamanho de cluster.
#   J. Custo em DBU/US$ e economia da detecção de mudança na fonte, por
#      frequência de execução (horária, diária, semanal).
#   K. Auditabilidade: resumo dos testes do notebook 04.
#   L. Linha de base: pandas x DuckDB x Spark na mesma carga (notebook 05).
#
# Cada seção é independente: se a tabela de origem ainda não existe (por
# exemplo, o plano de granularidade não foi rodado), a seção avisa e é pulada.
# ==============================================================================

dbutils.widgets.text("experimentos_tempo", "custo_modos,escalabilidade_anos,escalabilidade_uf,recursos")
dbutils.widgets.text("experimento_granularidade", "granularidade")
dbutils.widgets.dropdown("agravo", "dengue", ["dengue", "chikungunya", "zika"])
dbutils.widgets.text("uf", "MG")
dbutils.widgets.text("agravos_comparar", "dengue,chikungunya,zika")
dbutils.widgets.text("ano_inicio_analise", "2022")
dbutils.widgets.text("limiares_alerta", "100,300,500")
dbutils.widgets.text("n_bootstrap", "5000")
dbutils.widgets.text("ano_heatmap", "")
dbutils.widgets.text("populacao_minima_heatmap", "20000")
dbutils.widgets.dropdown("gerar_mapa", "sim", ["sim", "nao"])
dbutils.widgets.text("experimento_custo", "custo_modos")
dbutils.widgets.text("experimento_recursos", "recursos")
dbutils.widgets.text("experimento_linha_base", "linha_de_base,lb_3anos,lb_5anos,lb_11anos")
dbutils.widgets.text("horizonte_dias", "365")
dbutils.widgets.text("atualizacoes_por_semana", "")  # vazio = taxa observada no manifesto (ou 1)
dbutils.widgets.text("dbu_por_hora", "")             # vazio = taxa medida em system.billing (se houver)
dbutils.widgets.text("preco_dbu_usd", "")            # vazio = preço de tabela em system.billing.list_prices

# COMMAND ----------

# DBTITLE 1,Funções estatísticas
import math
import numpy as np
import pandas as pd
from scipy import stats

SEMENTE = 20261023


def bootstrap_ic(x, estatistica="media", B=5000, alfa=0.05, semente=SEMENTE):
    """IC percentil por bootstrap para a média ou a mediana."""
    x = np.asarray(x, dtype=float)
    x = x[~np.isnan(x)]
    if len(x) < 2 or B <= 0:
        return (np.nan, np.nan)
    rng = np.random.default_rng(semente)
    amostras = x[rng.integers(0, len(x), size=(B, len(x)))]
    est = amostras.mean(axis=1) if estatistica == "media" else np.median(amostras, axis=1)
    inf, sup = np.quantile(est, [alfa / 2, 1 - alfa / 2])
    return (float(inf), float(sup))


def descritiva(x, B=5000):
    """Estatística descritiva completa de uma amostra de tempos (ou qualquer medida)."""
    x = np.asarray(x, dtype=float)
    x = x[~np.isnan(x)]
    n = len(x)
    if n == 0:
        return {"n": 0}
    media = float(np.mean(x))
    dp = float(np.std(x, ddof=1)) if n > 1 else np.nan
    q1, mediana, q3 = (float(v) for v in np.quantile(x, [0.25, 0.5, 0.75]))
    if n > 1:
        t = stats.t.ppf(0.975, n - 1)
        ic_t = (media - t * dp / math.sqrt(n), media + t * dp / math.sqrt(n))
    else:
        ic_t = (np.nan, np.nan)
    ic_bm = bootstrap_ic(x, "media", B)
    ic_bmed = bootstrap_ic(x, "mediana", B)
    return {
        "n": n,
        "media": media,
        "dp": dp,
        "cv_pct": dp / media * 100 if media else np.nan,
        "mediana": mediana,
        "q1": q1,
        "q3": q3,
        "iqr": q3 - q1,
        "minimo": float(np.min(x)),
        "maximo": float(np.max(x)),
        "ic95_media_t_inf": ic_t[0],
        "ic95_media_t_sup": ic_t[1],
        "ic95_media_boot_inf": ic_bm[0],
        "ic95_media_boot_sup": ic_bm[1],
        "ic95_mediana_boot_inf": ic_bmed[0],
        "ic95_mediana_boot_sup": ic_bmed[1],
    }


def tabela_descritiva(df, grupos, coluna, B=5000, casas=3):
    linhas = []
    for chave, g in df.groupby(grupos, dropna=False, sort=True):
        chave = chave if isinstance(chave, tuple) else (chave,)
        linhas.append({**dict(zip(grupos, chave)), **descritiva(g[coluna].values, B)})
    out = pd.DataFrame(linhas)
    num = out.select_dtypes("number").columns.difference(["n"])
    out[num] = out[num].round(casas)
    return out


def concat_seguro(partes, **kw):
    """pd.concat que devolve uma tabela vazia (em vez de erro) quando não há partes."""
    partes = [p for p in partes if p is not None and len(p)]
    return pd.concat(partes, **kw) if partes else pd.DataFrame()


def holm(pvalores):
    """Correção de Holm-Bonferroni (devolve p ajustados na ordem original)."""
    p = np.asarray(pvalores, dtype=float)
    m = len(p)
    ordem = np.argsort(p)
    ajust = np.empty(m)
    acumulado = 0.0
    for posicao, i in enumerate(ordem):
        acumulado = max(acumulado, (m - posicao) * p[i])
        ajust[i] = min(1.0, acumulado)
    return ajust


def cliff_delta(a, b):
    a = np.asarray(a, dtype=float)
    b = np.asarray(b, dtype=float)
    if len(a) == 0 or len(b) == 0:
        return np.nan
    maior = (a[:, None] > b[None, :]).sum()
    menor = (a[:, None] < b[None, :]).sum()
    return float((maior - menor) / (len(a) * len(b)))


def magnitude_cliff(d):
    if d is None or np.isnan(d):
        return None
    d = abs(d)
    if d < 0.147:
        return "desprezível"
    if d < 0.33:
        return "pequeno"
    if d < 0.474:
        return "médio"
    return "grande"


def comparar_grupos(df, grupo, coluna):
    """Kruskal-Wallis entre os grupos e comparações par a par (Mann-Whitney,
    bilateral) com p ajustado por Holm e tamanho de efeito (delta de Cliff).
    Não supõe normalidade: tempos de execução costumam ter cauda à direita."""
    amostras = {k: g[coluna].dropna().values for k, g in df.groupby(grupo)}
    amostras = {k: v for k, v in amostras.items() if len(v) >= 2}
    if len(amostras) < 2:
        return None, pd.DataFrame()
    h, p_kw = stats.kruskal(*amostras.values())
    global_ = {"teste": "Kruskal-Wallis", "H": float(h), "gl": len(amostras) - 1, "p": float(p_kw)}
    nomes = sorted(amostras)
    pares = []
    for i in range(len(nomes)):
        for j in range(i + 1, len(nomes)):
            a, b = amostras[nomes[i]], amostras[nomes[j]]
            u, p = stats.mannwhitneyu(a, b, alternative="two-sided")
            d = cliff_delta(a, b)
            pares.append({
                "grupo_a": nomes[i], "grupo_b": nomes[j],
                "mediana_a": float(np.median(a)), "mediana_b": float(np.median(b)),
                "razao_medianas_a_b": float(np.median(a) / np.median(b)) if np.median(b) else np.nan,
                "U": float(u), "p": float(p), "cliff_delta": d, "efeito": magnitude_cliff(d),
            })
    pares = pd.DataFrame(pares)
    pares["p_holm"] = holm(pares["p"].values)
    return global_, pares


def wilson(k, n, z=1.96):
    """IC de Wilson para uma proporção (em %)."""
    if n is None or n == 0:
        return (np.nan, np.nan)
    p = k / n
    centro = (p + z * z / (2 * n)) / (1 + z * z / n)
    meia = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return (100 * (centro - meia), 100 * (centro + meia))


def _metricas_vetor(vp, fp, fn, vn):
    with np.errstate(divide="ignore", invalid="ignore"):
        sens = vp / (vp + fn) * 100
        esp = vn / (vn + fp) * 100
        vpp = vp / (vp + fp) * 100
        f1 = 2 * vp / (2 * vp + fp + fn)
    return sens, esp, vpp, f1


def avaliar_regras(df, regras, col_verdade="verdade", cluster="municipio_codigo_6",
                   B=5000, semente=SEMENTE):
    """Matriz de confusão e métricas de cada regra, com IC de Wilson e IC por
    bootstrap de conglomerado: reamostra MUNICÍPIOS (não município-ano), porque
    os anos de um mesmo município não são independentes."""
    verdade = df[col_verdade].astype(bool).values
    codigos, grupo = np.unique(df[cluster].astype(str).values, return_inverse=True)
    n_cl = len(codigos)
    rng = np.random.default_rng(semente)
    pesos = rng.multinomial(n_cl, np.full(n_cl, 1.0 / n_cl), size=B) if B > 0 and n_cl > 1 else None
    linhas = []
    for regra in regras:
        alerta = df[f"alerta_{regra}"].astype(bool).values
        cel = np.column_stack([
            alerta & verdade, alerta & ~verdade, ~alerta & verdade, ~alerta & ~verdade
        ]).astype(int)
        vp, fp, fn, vn = (int(v) for v in cel.sum(axis=0))
        sens, esp, vpp, f1 = _metricas_vetor(*(np.float64(v) for v in (vp, fp, fn, vn)))
        lin = {
            "regra": regra, "n": len(df), "municipios": n_cl,
            "VP": vp, "FP": fp, "FN": fn, "VN": vn,
            "sensibilidade_pct": sens, "especificidade_pct": esp, "vpp_pct": vpp, "f1": f1,
        }
        for nome, (k, n) in {
            "sensibilidade": (vp, vp + fn), "especificidade": (vn, vn + fp), "vpp": (vp, vp + fp),
        }.items():
            lin[f"{nome}_wilson_inf"], lin[f"{nome}_wilson_sup"] = wilson(k, n)
        if pesos is not None:
            por_cluster = np.zeros((n_cl, 4))
            np.add.at(por_cluster, grupo, cel)
            somas = pesos @ por_cluster  # (B, 4)
            bs = _metricas_vetor(somas[:, 0], somas[:, 1], somas[:, 2], somas[:, 3])
            for nome, vetor in zip(["sensibilidade", "especificidade", "vpp", "f1"], bs):
                lin[f"{nome}_boot_inf"], lin[f"{nome}_boot_sup"] = (
                    float(v) for v in np.nanquantile(vetor, [0.025, 0.975])
                )
        linhas.append(lin)
    out = pd.DataFrame(linhas)
    num = out.select_dtypes("number").columns.difference(["n", "municipios", "VP", "FP", "FN", "VN"])
    out[num] = out[num].round(4)
    return out


def mcnemar_regras(df, regras, col_verdade="verdade"):
    """McNemar exato (binomial nos pares discordantes) entre cada par de regras.
    escopo = todos (acerto geral), positivos (detecção = sensibilidade) ou
    negativos (silêncio correto = especificidade). Os mesmos município-ano são
    avaliados por todas as regras, então o teste é pareado."""
    verdade = df[col_verdade].astype(bool).values
    acerto = {r: df[f"alerta_{r}"].astype(bool).values == verdade for r in regras}
    linhas = []
    for escopo, mascara in [("todos", np.ones(len(df), bool)), ("positivos", verdade), ("negativos", ~verdade)]:
        for i in range(len(regras)):
            for j in range(i + 1, len(regras)):
                a, b = acerto[regras[i]][mascara], acerto[regras[j]][mascara]
                so_a, so_b = int((a & ~b).sum()), int((~a & b).sum())
                p = stats.binomtest(so_a, so_a + so_b, 0.5).pvalue if so_a + so_b > 0 else 1.0
                linhas.append({
                    "escopo": escopo, "regra_a": regras[i], "regra_b": regras[j],
                    "n": int(mascara.sum()), "acerta_so_a": so_a, "acerta_so_b": so_b,
                    "p_exato": float(p),
                })
    out = pd.DataFrame(linhas)
    if len(out):
        out["p_holm"] = np.nan
        for escopo, idx in out.groupby("escopo").groups.items():
            out.loc[idx, "p_holm"] = holm(out.loc[idx, "p_exato"].values)
    return out


def wilcoxon_pareado(a, b, B=5000, semente=SEMENTE):
    """Wilcoxon pareado de a vs b (ex.: |erro bruto| vs |erro nowcast|).
    Devolve a mediana das diferenças (a - b) com IC bootstrap e a correlação
    rank-bisserial (r > 0: a tende a ser maior que b)."""
    a = np.asarray(a, dtype=float)
    b = np.asarray(b, dtype=float)
    ok = ~(np.isnan(a) | np.isnan(b))
    a, b = a[ok], b[ok]
    d = a - b
    nz = d[d != 0]
    if len(nz) < 2:
        return {"n": len(d)}
    res = stats.wilcoxon(a, b, zero_method="wilcox")
    postos = stats.rankdata(np.abs(nz))
    w_mais, w_menos = postos[nz > 0].sum(), postos[nz < 0].sum()
    ic = bootstrap_ic(d, "mediana", B, semente=semente)
    return {
        "n": int(len(d)), "W": float(res.statistic), "p": float(res.pvalue),
        "mediana_a": float(np.median(a)), "mediana_b": float(np.median(b)),
        "mediana_diferenca": float(np.median(d)),
        "ic95_mediana_diferenca_inf": ic[0], "ic95_mediana_diferenca_sup": ic[1],
        "r_rank_bisserial": float((w_mais - w_menos) / (w_mais + w_menos)),
        "pct_pares_a_maior": float((d > 0).mean() * 100),
    }


def ajuste_escalabilidade(x, y):
    """Regressão linear y = a + b·x e elasticidade log-log (inclinação de
    log y em log x: 1 = cresce proporcionalmente; < 1 = sublinear)."""
    x = np.asarray(x, dtype=float)
    y = np.asarray(y, dtype=float)
    ok = (x > 0) & (y > 0) & ~np.isnan(x) & ~np.isnan(y)
    x, y = x[ok], y[ok]
    if len(np.unique(x)) < 2:
        return {}
    lin = stats.linregress(x, y)
    log = stats.linregress(np.log10(x), np.log10(y))
    t = stats.t.ppf(0.975, len(x) - 2)
    return {
        "n": int(len(x)),
        "intercepto": lin.intercept,
        "inclinacao_s_por_registro": lin.slope,
        "inclinacao_s_por_milhao": lin.slope * 1e6,
        "inclinacao_ic95_inf_s_por_milhao": (lin.slope - t * lin.stderr) * 1e6,
        "inclinacao_ic95_sup_s_por_milhao": (lin.slope + t * lin.stderr) * 1e6,
        "r2_linear": lin.rvalue ** 2,
        "elasticidade_loglog": log.slope,
        "elasticidade_ic95_inf": log.slope - t * log.stderr,
        "elasticidade_ic95_sup": log.slope + t * log.stderr,
        "r2_loglog": log.rvalue ** 2,
    }


def cramer_v(tabela):
    """Qui-quadrado de independência e V de Cramér para uma tabela de contagens."""
    tabela = np.asarray(tabela, dtype=float)
    tabela = tabela[tabela.sum(axis=1) > 0][:, tabela.sum(axis=0) > 0]
    chi2, p, gl, _ = stats.chi2_contingency(tabela)
    n = tabela.sum()
    k = min(tabela.shape) - 1
    return {"qui2": float(chi2), "gl": int(gl), "p": float(p),
            "v_cramer": float(math.sqrt(chi2 / (n * k))) if k > 0 else np.nan, "n": int(n)}

# COMMAND ----------

# DBTITLE 1,Funções de gráficos (paleta validada, marcas finas, eixos discretos)
import matplotlib
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap

# Paleta categórica (ordem fixa) e rampa sequencial azul. Para dengue,
# chikungunya e zika usam-se só os 3 primeiros slots, que passam a validação de
# daltonismo para todos os pares (inclusive em gráficos de dispersão e mapas).
CATEGORICA = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6", "#e34948"]
COR_AGRAVO = {"dengue": CATEGORICA[0], "chikungunya": CATEGORICA[1], "zika": CATEGORICA[2]}
NOME_AGRAVO = {"dengue": "Dengue", "chikungunya": "Chikungunya", "zika": "Zika"}
RAMPA_AZUL = ["#cde2fb", "#b7d3f6", "#9ec5f4", "#86b6ef", "#6da7ec", "#5598e7", "#3987e5",
              "#2a78d6", "#256abf", "#1c5cab", "#184f95", "#104281", "#0d366b"]
CMAP_SEQ = LinearSegmentedColormap.from_list("seq_azul", RAMPA_AZUL)
TINTA = "#0b0b0b"
TINTA_2 = "#52514e"
NEUTRO = "#8a8984"
GRADE = "#e4e3df"
SUPERFICIE = "#fcfcfb"


def estilo():
    matplotlib.rcParams.update({
        "figure.facecolor": SUPERFICIE, "axes.facecolor": SUPERFICIE,
        "savefig.facecolor": SUPERFICIE,
        "font.size": 10, "axes.titlesize": 11, "axes.titleweight": "bold",
        "axes.labelcolor": TINTA_2, "axes.edgecolor": GRADE,
        "xtick.color": TINTA_2, "ytick.color": TINTA_2, "text.color": TINTA,
        "axes.spines.top": False, "axes.spines.right": False,
        "axes.grid": True, "grid.color": GRADE, "grid.linewidth": 0.8,
        "axes.axisbelow": True, "lines.linewidth": 2, "legend.frameon": False,
    })


estilo()

from matplotlib.axes import Axes as _Axes
if not getattr(_Axes.errorbar, "_seguro", False):
    _errorbar_original = _Axes.errorbar

    def _errorbar_seguro(self, x, y, yerr=None, xerr=None, **kw):
        """Barras de erro com comprimento negativo ou NaN viram 0 (o matplotlib
        recusa valores negativos, que aparecem quando o IC bootstrap não contém
        a estimativa pontual)."""
        def _lim(e):
            if e is None:
                return None
            a = np.asarray(e, dtype=float)
            return np.where(np.isnan(a), 0.0, np.clip(a, 0, None))
        return _errorbar_original(self, x, y, yerr=_lim(yerr), xerr=_lim(xerr), **kw)

    _errorbar_seguro._seguro = True
    _Axes.errorbar = _errorbar_seguro


def boxplot_por_grupo(df, grupo, valor, painel=None, titulo="", rotulo_y="Tempo (s)", log=False):
    """Boxplot com os pontos de cada repetição. A identidade vem do rótulo do
    eixo, não da cor (todas as caixas em cinza neutro)."""
    paineis = sorted(df[painel].dropna().unique()) if painel else [None]
    n = len(paineis)
    colunas = min(3, n)
    linhas = math.ceil(n / colunas)
    fig, eixos = plt.subplots(linhas, colunas, figsize=(4.6 * colunas, 3.6 * linhas), squeeze=False)
    rng = np.random.default_rng(SEMENTE)
    for k, p in enumerate(paineis):
        ax = eixos[k // colunas][k % colunas]
        d = df if p is None else df[df[painel] == p]
        grupos = sorted(d[grupo].dropna().unique())
        dados = [d.loc[d[grupo] == g, valor].dropna().values for g in grupos]
        ax.boxplot(dados, widths=0.5, showfliers=False, patch_artist=True,
                   boxprops={"facecolor": "#eeeeec", "edgecolor": NEUTRO},
                   medianprops={"color": TINTA, "linewidth": 2},
                   whiskerprops={"color": NEUTRO}, capprops={"color": NEUTRO})
        for i, v in enumerate(dados, start=1):
            ax.scatter(i + rng.uniform(-0.12, 0.12, len(v)), v, s=12, color=CATEGORICA[0],
                       alpha=0.7, linewidths=0, zorder=3)
        ax.set_xticks(range(1, len(grupos) + 1))
        ax.set_xticklabels(grupos, rotation=30, ha="right")
        ax.set_title(str(p) if p is not None else titulo, loc="left")
        ax.set_ylabel(rotulo_y)
        if log and any(len(v) and (np.asarray(v) > 0).any() for v in dados):
            ax.set_yscale("log")
        ax.grid(axis="x", visible=False)
    for k in range(n, linhas * colunas):
        eixos[k // colunas][k % colunas].axis("off")
    if painel and titulo:
        fig.suptitle(titulo, x=0.01, ha="left", fontweight="bold")
    fig.tight_layout()
    return fig


def grafico_escalabilidade(pontos, x, y, grupo, titulo, rotulo_x, rotulo_y="Tempo de processamento (s)"):
    """Cada repetição como ponto; a linha liga as medianas de cada configuração."""
    fig, ax = plt.subplots(figsize=(6.4, 4.2))
    ax.scatter(pontos[x], pontos[y], s=14, color=CATEGORICA[0], alpha=0.5, linewidths=0, label="repetição")
    med = pontos.groupby(grupo).agg(xm=(x, "median"), ym=(y, "median"),
                                    q1=(y, lambda v: v.quantile(0.25)),
                                    q3=(y, lambda v: v.quantile(0.75))).sort_values("xm")
    ax.errorbar(med["xm"], med["ym"], yerr=[med["ym"] - med["q1"], med["q3"] - med["ym"]],
                color=TINTA, marker="o", markersize=6, linewidth=2, capsize=3, label="mediana (IQR)")
    for nome, lin in med.iterrows():
        ax.annotate(str(nome), (lin["xm"], lin["ym"]), textcoords="offset points", xytext=(6, -12),
                    fontsize=8, color=TINTA_2)
    ax.set_xlabel(rotulo_x)
    ax.set_ylabel(rotulo_y)
    ax.set_title(titulo, loc="left")
    ax.legend(loc="upper left")
    fig.tight_layout()
    return fig


def grafico_barras_ic(df, categoria, serie, valor, inf, sup, titulo, rotulo_y, cores=None, nomes=None):
    """Barras agrupadas com IC 95% (até 3 séries)."""
    cats = sorted(df[categoria].unique())
    series = list(dict.fromkeys(df[serie]))
    if cores:  # ordem fixa da paleta (dengue, chikungunya, zika), nunca a alfabética
        series = [k for k in cores if k in series] + [k for k in series if k not in cores]
    largura = 0.8 / max(1, len(series))
    fig, ax = plt.subplots(figsize=(max(6, 1.2 * len(cats) * len(series) / 1.5), 4.2))
    for i, s in enumerate(series):
        d = df[df[serie] == s].set_index(categoria).reindex(cats)
        pos = np.arange(len(cats)) + (i - (len(series) - 1) / 2) * largura
        cor = (cores or {}).get(s, CATEGORICA[i])
        ax.bar(pos, d[valor], width=largura * 0.92, color=cor, label=(nomes or {}).get(s, s))
        ax.errorbar(pos, d[valor], yerr=[d[valor] - d[inf], d[sup] - d[valor]], fmt="none",
                    ecolor=TINTA_2, elinewidth=1, capsize=2)
    ax.set_xticks(np.arange(len(cats)))
    ax.set_xticklabels([str(c) for c in cats])
    ax.set_ylabel(rotulo_y)
    ax.set_title(titulo, loc="left")
    ax.grid(axis="x", visible=False)
    ax.legend(loc="upper left", bbox_to_anchor=(1.0, 1.0))
    fig.tight_layout()
    return fig


def heatmap(matriz, linhas, colunas, titulo, rotulo_barra, rotulo_x="", rotulo_y="", vmax=None,
            anotar=False, formato="{:.0f}"):
    matriz = np.asarray(matriz, dtype=float)
    if matriz.size == 0 or np.all(np.isnan(matriz)):
        print(f"[heatmap] '{titulo}': sem dados; figura não gerada.")
        return None
    if vmax is not None and (np.isnan(vmax) or vmax <= 0):
        vmax = None
    fig, ax = plt.subplots(figsize=(max(6, 0.18 * len(colunas) + 3), max(3.2, 0.24 * len(linhas) + 1.5)))
    im = ax.imshow(matriz, aspect="auto", cmap=CMAP_SEQ, vmin=0, vmax=vmax, interpolation="nearest")
    ax.set_yticks(range(len(linhas)))
    ax.set_yticklabels(linhas, fontsize=8)
    passo = max(1, len(colunas) // 26)
    ax.set_xticks(range(0, len(colunas), passo))
    ax.set_xticklabels([str(c) for c in colunas][::passo], fontsize=8)
    ax.set_xlabel(rotulo_x)
    ax.set_ylabel(rotulo_y)
    ax.grid(False)
    if anotar:
        lim = np.nanmax(matriz) if vmax is None else vmax
        for i in range(matriz.shape[0]):
            for j in range(matriz.shape[1]):
                v = matriz[i, j]
                if not np.isnan(v):
                    ax.text(j, i, formato.format(v), ha="center", va="center", fontsize=7,
                            color="white" if v > 0.55 * lim else TINTA)
    barra = fig.colorbar(im, ax=ax, fraction=0.03, pad=0.02)
    barra.set_label(rotulo_barra)
    barra.outline.set_visible(False)
    ax.set_title(titulo, loc="left")
    fig.tight_layout()
    return fig

# COMMAND ----------

# DBTITLE 1,Configuração e pasta de saída
import os
import json
from datetime import datetime, timezone

from pyspark.sql import functions as F

CATALOGOS = [r[0] for r in spark.sql("SHOW CATALOGS").collect()]
CATALOG = next((c for c in CATALOGOS if c.lower() in {"workspace", "main"}), None) or next(
    c for c in CATALOGOS if c.lower() not in {"hive_metastore", "system", "samples"}
)
METRICAS = f"{CATALOG}.arboviroses_metricas"
EXPERIMENTOS_TEMPO = [e.strip() for e in dbutils.widgets.get("experimentos_tempo").split(",") if e.strip()]
EXP_GRANULARIDADE = dbutils.widgets.get("experimento_granularidade").strip()
AGRAVO = dbutils.widgets.get("agravo")
UF = dbutils.widgets.get("uf").strip().upper() or "MG"
AGRAVOS_COMPARAR = [a.strip() for a in dbutils.widgets.get("agravos_comparar").split(",") if a.strip()]
ANO_INICIO = int(dbutils.widgets.get("ano_inicio_analise") or 2022)
LIMIARES = [float(v) for v in dbutils.widgets.get("limiares_alerta").split(",") if v.strip()]
B = int(dbutils.widgets.get("n_bootstrap") or 5000)
ANO_CORRENTE = datetime.now(timezone.utc).year
POP_MIN_HEATMAP = int(dbutils.widgets.get("populacao_minima_heatmap") or 20000)
GERAR_MAPA = dbutils.widgets.get("gerar_mapa") == "sim"
SCHEMA = f"{AGRAVO}_{UF.lower()}"

UF_CODIGO = {
    "RO": 11, "AC": 12, "AM": 13, "RR": 14, "PA": 15, "AP": 16, "TO": 17, "MA": 21, "PI": 22,
    "CE": 23, "RN": 24, "PB": 25, "PE": 26, "AL": 27, "SE": 28, "BA": 29, "MG": 31, "ES": 32,
    "RJ": 33, "SP": 35, "PR": 41, "SC": 42, "RS": 43, "MS": 50, "MT": 51, "GO": 52, "DF": 53,
}

spark.sql(f"CREATE VOLUME IF NOT EXISTS {METRICAS}.arquivos")
OUT_DIR = f"/Volumes/{CATALOG}/arboviroses_metricas/arquivos/analise_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
os.makedirs(OUT_DIR, exist_ok=True)
SALVOS = []


def salvar(pdf, nome, mostrar=True):
    if pdf is None or len(pdf) == 0:
        # display() de uma tabela pandas vazia falha no Databricks
        # (CANNOT_INFER_EMPTY_SCHEMA); avisa em vez de mostrar.
        print(f"[{nome}] sem linhas – nada a salvar (verifique se o experimento correspondente já rodou).")
        return
    caminho = os.path.join(OUT_DIR, f"{nome}.csv")
    pdf.to_csv(caminho, index=False, encoding="utf-8-sig")
    SALVOS.append(caminho)
    if mostrar:
        display(pdf)


def salvar_fig(fig, nome):
    """Salva PNG e PDF e mostra a figura. Nunca derruba a célula: se um eixo em
    escala log não tiver valores positivos, volta para escala linear e tenta de
    novo; qualquer outro problema vira um aviso. A figura é sempre fechada (senão
    o Databricks tenta desenhá-la de novo no fim da célula e mostra
    'Error in callback _draw_all_if_interactive')."""
    if fig is None:
        return

    def _gravar():
        for ext in ("png", "pdf"):
            caminho = os.path.join(OUT_DIR, f"{nome}.{ext}")
            fig.savefig(caminho, dpi=200, bbox_inches="tight")
            if caminho not in SALVOS:
                SALVOS.append(caminho)

    try:
        try:
            _gravar()
        except ValueError as e:
            if "log" not in str(e).lower():
                raise
            for ax in fig.axes:
                if ax.get_yscale() == "log":
                    ax.set_yscale("linear")
                if ax.get_xscale() == "log":
                    ax.set_xscale("linear")
            print(f"[{nome}] sem valores positivos para escala log; figura em escala linear.")
            _gravar()
        plt.show()
    except Exception as e:
        print(f"[{nome}] figura não gerada: {str(e)[:200]}")
    finally:
        plt.close(fig)


def tabela_existe(nome):
    return spark.catalog.tableExists(nome)


print(f"Resultados em: {OUT_DIR}")

# COMMAND ----------

# DBTITLE 1,A. Custo computacional: estatística descritiva por camada e configuração
CAMADAS_PROCESSAMENTO = ["bronze", "silver", "ibge", "gold_calculo"]
CHAVES_RUN = ["experimento", "configuracao", "repeticao", "agravo", "uf", "schema_analise",
              "ano_inicio_fonte", "n_anos_fonte", "run_id"]
tempos_long = pd.DataFrame()

if not tabela_existe(f"{METRICAS}.pipeline_metrics"):
    print("Sem métricas: rode o notebook 02 (plano custo_modos) primeiro.")
else:
    m = (
        spark.table(f"{METRICAS}.pipeline_metrics")
        .filter(F.col("experimento").isin(EXPERIMENTOS_TEMPO))
        .toPandas()
    )
    m = m[~m["aquecimento"].fillna(False).astype(bool)]
    m = m[~m["configuracao"].fillna("").str.startswith("preparacao")]

    if m.empty:
        print(f"Nenhuma execução válida dos experimentos {EXPERIMENTOS_TEMPO} em pipeline_metrics. "
              "Rode o notebook 02 com modo = executar (o modo planejar não grava métricas).")
    else:
        # Execuções em que a fonte foi de fato baixada no meio do experimento (o
        # OpenDataSUS publicou uma versão nova): o tempo da verificação deixa de ser
        # comparável, então essas execuções saem da análise e são listadas.
        verif = m[m["camada"] == "verificacao_fonte"]
        com_download = verif.loc[~verif["observacao"].fillna("").str.contains("baixados=nenhum"), "run_id"]
        excluidas = m[m["run_id"].isin(com_download)].drop_duplicates("run_id")[CHAVES_RUN]
        if len(excluidas):
            print(f"{len(excluidas)} execução(ões) com download durante o experimento foram excluídas:")
            salvar(excluidas, "A0_execucoes_excluidas_download")
        m = m[~m["run_id"].isin(com_download)]

        # Totais por execução
        # registros = linhas da Silver da UF (gravadas na métrica gold_calculo). A
        # Bronze conta o arquivo NACIONAL e não serve para comparar UFs.
        por_run = m.groupby("run_id").agg(**{c: (c, "first") for c in CHAVES_RUN if c != "run_id"}).reset_index()
        por_run = por_run.merge(
            m[m["camada"] == "gold_calculo"].groupby("run_id")["registros_processados"].max()
            .rename("registros").reset_index(),
            on="run_id", how="left",
        )
        pivo = m.pivot_table(index="run_id", columns="camada", values="duracao_segundos", aggfunc="sum")
        presentes = [c for c in CAMADAS_PROCESSAMENTO if c in pivo.columns]
        totais = pd.DataFrame({
            "TOTAL_processamento": pivo[presentes].sum(axis=1, min_count=1).where(
                pivo.get("gold_calculo", pd.Series(index=pivo.index, dtype=float)).notna()
            ),
            "TOTAL_execucao": pivo.sum(axis=1, min_count=1),
        }).reset_index()
        totais_long = totais.melt(id_vars="run_id", var_name="camada", value_name="duracao_segundos").dropna()

        tempos_long = pd.concat([
            m[["run_id", "camada", "duracao_segundos"]], totais_long
        ]).merge(por_run, on="run_id", how="left")

        desc_tempos = tabela_descritiva(tempos_long, ["experimento", "configuracao", "camada"], "duracao_segundos", B)
        salvar(desc_tempos, "A1_tempo_descritiva_por_camada")

        # Vazão: registros por segundo no processamento completo da execução
        vazao = totais.merge(por_run, on="run_id")
        vazao = vazao[vazao["TOTAL_processamento"].notna() & (vazao["registros"] > 0)]
        vazao["registros_por_segundo"] = vazao["registros"] / vazao["TOTAL_processamento"]
        if len(vazao):
            salvar(tabela_descritiva(vazao, ["experimento", "configuracao"], "registros_por_segundo", B, casas=1),
                   "A2_vazao_registros_por_segundo")

# COMMAND ----------

# DBTITLE 1,A. Custo computacional: testes entre configurações e boxplots
if len(tempos_long):
    globais, pares_todos = [], []
    for (exp, camada), g in tempos_long.groupby(["experimento", "camada"]):
        glob, pares = comparar_grupos(g, "configuracao", "duracao_segundos")
        if glob:
            globais.append({"experimento": exp, "camada": camada, **glob})
            pares_todos.append(pares.assign(experimento=exp, camada=camada))
    if globais:
        salvar(pd.DataFrame(globais), "A3_kruskal_wallis_por_camada")
        salvar(concat_seguro(pares_todos, ignore_index=True), "A4_comparacoes_pareadas_holm")

    camadas_fig = ["TOTAL_execucao", "verificacao_fonte", "bronze", "silver", "gold_calculo", "gold_manutencao"]
    for exp, g in tempos_long.groupby("experimento"):
        g = g[g["camada"].isin(camadas_fig)]
        fig = boxplot_por_grupo(g, "configuracao", "duracao_segundos", painel="camada",
                                titulo=f"Tempo por camada – {exp}", log=True)
        salvar_fig(fig, f"A5_boxplot_{exp}")

# COMMAND ----------

# DBTITLE 1,B. Escalabilidade: tempo x tamanho da entrada (anos e UFs)
if len(tempos_long):
    ajustes = []
    for exp in ["escalabilidade_anos", "escalabilidade_uf"]:
        g = tempos_long[(tempos_long["experimento"] == exp) & (tempos_long["camada"] == "TOTAL_processamento")]
        if g.empty:
            print(f"{exp}: sem execuções.")
            continue
        aj = ajuste_escalabilidade(g["registros"], g["duracao_segundos"])
        ajustes.append({"experimento": exp, "camada": "TOTAL_processamento", **aj})
        for camada in CAMADAS_PROCESSAMENTO:
            gc = tempos_long[(tempos_long["experimento"] == exp) & (tempos_long["camada"] == camada)]
            if len(gc):
                ajustes.append({"experimento": exp, "camada": camada,
                                **ajuste_escalabilidade(gc["registros"], gc["duracao_segundos"])})
        fig = grafico_escalabilidade(
            g.assign(registros_milhoes=g["registros"] / 1e6), "registros_milhoes", "duracao_segundos",
            "configuracao", f"Escalabilidade – {exp}", "Registros processados (milhões)",
        )
        salvar_fig(fig, f"B1_{exp}")
    if ajustes:
        salvar(pd.DataFrame(ajustes).round(4), "B2_ajustes_escalabilidade")

# COMMAND ----------

# DBTITLE 1,C. Granularidade: UF/município x ano/semana/dia
ORDEM_NIVEIS = ["uf_ano", "uf_semana", "uf_dia", "municipio_ano", "municipio_semana", "municipio_dia"]

if not tabela_existe(f"{METRICAS}.benchmark_granularidade"):
    print("Sem benchmark: rode o notebook 02 com o plano granularidade.")
else:
    bench = (
        spark.table(f"{METRICAS}.benchmark_granularidade")
        .filter((F.col("experimento") == EXP_GRANULARIDADE) & ~F.col("aquecimento"))
        .toPandas()
    )
    if bench.empty:
        print(f"Nenhuma linha para o experimento {EXP_GRANULARIDADE!r}.")
    else:
        desc_gran = tabela_descritiva(bench, ["uf", "nivel", "linhas_saida"], "duracao_segundos", B, casas=4)
        desc_gran["nivel"] = pd.Categorical(desc_gran["nivel"], ORDEM_NIVEIS, ordered=True)
        salvar(desc_gran.sort_values(["uf", "nivel"]), "C1_granularidade_descritiva")

        friedman = []
        for (uf, run), g in bench.groupby(["uf", "run_id"]):
            tab = g.pivot_table(index="repeticao_interna", columns="nivel", values="duracao_segundos").dropna()
            if tab.shape[0] >= 3 and tab.shape[1] >= 3:
                est, p = stats.friedmanchisquare(*[tab[c].values for c in tab.columns])
                friedman.append({"uf": uf, "run_id": run, "rodadas": tab.shape[0], "niveis": tab.shape[1],
                                 "qui2_friedman": float(est), "p": float(p)})
        if friedman:
            salvar(pd.DataFrame(friedman), "C2_granularidade_friedman")

        bench["nivel"] = pd.Categorical(bench["nivel"], ORDEM_NIVEIS, ordered=True)
        fig = boxplot_por_grupo(bench.sort_values("nivel").assign(nivel=lambda d: d["nivel"].astype(str)),
                                "nivel", "duracao_segundos", painel="uf",
                                titulo="Custo de agregação por granularidade", log=True)
        salvar_fig(fig, "C3_granularidade_boxplot")

# COMMAND ----------

# DBTITLE 1,D. Regras de alerta: IC de Wilson, bootstrap por município e McNemar
t_alertas = f"{CATALOG}.{SCHEMA}.gold_{AGRAVO}_alertas_municipio_ano"
if not tabela_existe(t_alertas):
    print(f"Tabela {t_alertas} não existe: rode o pipeline para {AGRAVO}/{UF}.")
elif "entra_avaliacao" not in spark.table(t_alertas).columns:
    print("A tabela foi gerada por uma versão anterior do pipeline: rode o 01 (v10) uma vez.")
else:
    al = spark.table(t_alertas).filter(F.col("entra_avaliacao")).toPandas()
if tabela_existe(t_alertas) and "entra_avaliacao" in spark.table(t_alertas).columns and al.empty:
    print("Nenhum município-ano com entra_avaliacao = verdadeiro (anos completos com histórico "
          "suficiente). Confira a tabela e o widget ano_inicio_analise do pipeline.")
elif tabela_existe(t_alertas) and "entra_avaliacao" in spark.table(t_alertas).columns:
    regras = sorted(c[len("semana_alerta_"):] for c in al.columns if c.startswith("semana_alerta_"))
    for r in regras:
        al[f"alerta_{r}"] = al[f"semana_alerta_{r}"].notna()

    geral, por_ano, mcn = [], [], []
    for lim in LIMIARES:
        al["verdade"] = al["incidencia_anual_100mil"] >= lim
        geral.append(avaliar_regras(al, regras, B=B).assign(limiar=lim))
        mcn.append(mcnemar_regras(al, regras).assign(limiar=lim))
        for ano, g in al.groupby("ano_epi"):
            por_ano.append(avaliar_regras(g, regras, B=0).assign(limiar=lim, ano=int(ano)))
    geral = concat_seguro(geral, ignore_index=True)
    salvar(geral, "D1_alertas_metricas_ic")
    salvar(concat_seguro(mcn, ignore_index=True), "D2_alertas_mcnemar")
    salvar(concat_seguro(por_ano, ignore_index=True), "D3_alertas_por_ano")

    # Figura: sensibilidade x especificidade com IC bootstrap, por limiar
    fig, eixos = plt.subplots(1, len(LIMIARES), figsize=(4.2 * len(LIMIARES), 3.8), squeeze=False, sharey=True)
    for k, lim in enumerate(LIMIARES):
        ax = eixos[0][k]
        d = geral[geral["limiar"] == lim]
        for i, (_, lin) in enumerate(d.iterrows()):
            cor = CATEGORICA[i]
            ax.errorbar(
                lin["especificidade_pct"], lin["sensibilidade_pct"],
                xerr=[[lin["especificidade_pct"] - lin.get("especificidade_boot_inf", np.nan)],
                      [lin.get("especificidade_boot_sup", np.nan) - lin["especificidade_pct"]]],
                yerr=[[lin["sensibilidade_pct"] - lin.get("sensibilidade_boot_inf", np.nan)],
                      [lin.get("sensibilidade_boot_sup", np.nan) - lin["sensibilidade_pct"]]],
                fmt="o", color=cor, markersize=7, capsize=3, label=lin["regra"],
            )
        ax.set_title(f"Limiar {lim:.0f}/100 mil", loc="left")
        ax.set_xlabel("Especificidade (%)")
        if k == 0:
            ax.set_ylabel("Sensibilidade (%)")
    eixos[0][0].legend(loc="lower left", fontsize=8)
    fig.suptitle("Regras de alerta (IC 95% bootstrap por município)", x=0.01, ha="left", fontweight="bold")
    fig.tight_layout()
    salvar_fig(fig, "D4_alertas_sens_esp")

# COMMAND ----------

# DBTITLE 1,E. Nowcasting: dado bruto x corrigido (Wilcoxon pareado)
t_now = f"{CATALOG}.{SCHEMA}.gold_{AGRAVO}_nowcast_estado"
if not tabela_existe(t_now):
    print(f"Tabela {t_now} não existe.")
else:
    nc = (
        spark.table(t_now)
        .filter((F.col("ano_epi") >= ANO_INICIO) & (F.col("ano_epi") < ANO_CORRENTE)
                & (F.col("casos_final") >= 50) & F.col("casos_nowcast").isNotNull())
        .toPandas()
    )
    linhas = []
    for d, g in nc.groupby("defasagem_semanas"):
        res = wilcoxon_pareado(g["erro_pct_bruto"].abs(), g["erro_pct_nowcast"].abs(), B=B)
        linhas.append({"defasagem_semanas": int(d), **res})
    tab_nc = pd.DataFrame(linhas).round(4)
    tab_nc = tab_nc.rename(columns={
        "mediana_a": "erro_abs_mediano_bruto_pct", "mediana_b": "erro_abs_mediano_nowcast_pct",
        "pct_pares_a_maior": "pct_semanas_bruto_pior",
    })
    salvar(tab_nc, "E1_nowcast_wilcoxon")
    print("Observação: semanas consecutivas são autocorrelacionadas; o p do Wilcoxon\n"
          "deve ser lido como descritivo, e o IC bootstrap da mediana é aproximado.")

    if len(nc):
        fig, ax = plt.subplots(figsize=(6.4, 4))
        defs = sorted(nc["defasagem_semanas"].unique())
        pos = np.arange(len(defs))
        for i, (col, nome) in enumerate([("erro_pct_bruto", "Dado bruto"), ("erro_pct_nowcast", "Nowcast")]):
            med = [nc.loc[nc["defasagem_semanas"] == d, col].abs().median() for d in defs]
            q1 = [nc.loc[nc["defasagem_semanas"] == d, col].abs().quantile(0.25) for d in defs]
            q3 = [nc.loc[nc["defasagem_semanas"] == d, col].abs().quantile(0.75) for d in defs]
            x = pos + (i - 0.5) * 0.35
            ax.bar(x, med, width=0.32, color=CATEGORICA[i], label=nome)
            ax.errorbar(x, med, yerr=[np.subtract(med, q1), np.subtract(q3, med)], fmt="none",
                        ecolor=TINTA_2, elinewidth=1, capsize=2)
        ax.set_xticks(pos)
        ax.set_xticklabels([f"D{d}" for d in defs])
        ax.set_xlabel("Defasagem de informação (semanas)")
        ax.set_ylabel("Erro absoluto (%) – mediana e IQR")
        ax.set_title("Erro semanal estadual: bruto x nowcast", loc="left")
        ax.grid(axis="x", visible=False)
        ax.legend()
        fig.tight_layout()
        salvar_fig(fig, "E2_nowcast_erro")

# COMMAND ----------

# DBTITLE 1,F. Análise de sensibilidade: rodadas exportadas
pasta_exp = f"/Volumes/{CATALOG}/{SCHEMA}/raw/exportacoes"
rodadas = []
if os.path.isdir(pasta_exp):
    for rot in sorted(os.listdir(pasta_exp)):
        arq = os.path.join(pasta_exp, rot, "avaliacao_alertas.csv")
        if os.path.exists(arq):
            d = pd.read_csv(arq)
            par = {}
            arq_par = os.path.join(pasta_exp, rot, "parametros.json")
            if os.path.exists(arq_par):
                par = json.load(open(arq_par, encoding="utf-8"))
            d["rotulo_execucao"] = rot
            d["semanas_consecutivas_param"] = par.get("semanas_consecutivas_alerta")
            d["anos_excluidos_canal"] = ",".join(str(a) for a in par.get("anos_excluidos_canal", []))
            d["data_disponibilidade"] = par.get("data_disponibilidade")
            rodadas.append(d)
if not rodadas:
    print(f"Nenhuma rodada exportada em {pasta_exp}. Rode o plano sensibilidade do notebook 02.")
else:
    sens = concat_seguro(rodadas, ignore_index=True)
    cols = [c for c in ["rotulo_execucao", "semanas_consecutivas_param", "anos_excluidos_canal",
                        "data_disponibilidade", "regra", "municipios_ano_avaliados", "VP", "FP", "FN", "VN",
                        "sensibilidade_pct", "sensibilidade_ic95_inf", "sensibilidade_ic95_sup",
                        "especificidade_pct", "vpp_pct", "f1", "antecedencia_mediana_semanas"]
            if c in sens.columns]
    salvar(sens[cols], "F1_sensibilidade_rodadas")
    salvar(sens.pivot_table(index="regra", columns="rotulo_execucao", values="f1").round(3).reset_index(),
           "F2_sensibilidade_f1_pivo")

    fig, ax = plt.subplots(figsize=(7, 0.42 * sens["rotulo_execucao"].nunique() + 1.6))
    rotulos = sorted(sens["rotulo_execucao"].unique())
    for i, regra in enumerate(sorted(sens["regra"].unique())):
        d = sens[sens["regra"] == regra].set_index("rotulo_execucao").reindex(rotulos)
        ax.plot(d["f1"], range(len(rotulos)), "o", color=CATEGORICA[i], markersize=7, label=regra)
    ax.set_yticks(range(len(rotulos)))
    ax.set_yticklabels(rotulos)
    ax.set_xlabel("F1")
    ax.set_title("F1 das regras em cada rodada de sensibilidade", loc="left")
    ax.legend(loc="lower right", fontsize=8)
    fig.tight_layout()
    salvar_fig(fig, "F3_sensibilidade_f1")

# COMMAND ----------

# DBTITLE 1,G. Comparação entre doenças: incidência anual, sazonalidade e correlação
disponiveis = [a for a in AGRAVOS_COMPARAR
               if tabela_existe(f"{CATALOG}.{a}_{UF.lower()}.gold_{a}_incidencia")]
print(f"Agravos com tabelas para {UF}: {disponiveis or 'nenhum'}")

if disponiveis:
    inc = concat_seguro([
        spark.table(f"{CATALOG}.{a}_{UF.lower()}.gold_{a}_incidencia")
        .filter(F.col("nivel").isin("UF_ANO", "UF_SEMANA", "SEXO_ANO") & (F.col("ano_analise") >= ANO_INICIO))
        .toPandas().assign(agravo=a)
        for a in disponiveis
    ], ignore_index=True)

    anual = inc[inc["nivel"] == "UF_ANO"].sort_values(["agravo", "ano_analise"])
    disponiveis = disponiveis if len(anual) else []
    salvar(anual[["agravo", "ano_analise", "casos_provaveis", "populacao", "coef_incidencia_100mil",
                  "ic95_inf", "ic95_sup"]], "G1_incidencia_anual_por_agravo")
    fig = None if anual.empty else grafico_barras_ic(
        anual, "ano_analise", "agravo", "coef_incidencia_100mil", "ic95_inf", "ic95_sup",
        f"Casos prováveis por 100 mil habitantes – {UF} ({ANO_CORRENTE} parcial)",
        "Incidência por 100 mil hab.", cores=COR_AGRAVO, nomes=NOME_AGRAVO,
    )
    if fig is not None:
        salvar_fig(fig, "G2_incidencia_anual")

    sexo = inc[inc["nivel"] == "SEXO_ANO"]
    if len(sexo):
        salvar(sexo[["agravo", "ano_analise", "nome", "casos_provaveis", "populacao",
                     "coef_incidencia_100mil", "ic95_inf", "ic95_sup"]].rename(columns={"nome": "sexo"}),
               "G3_incidencia_por_sexo")

    # Sazonalidade: incidência semanal mediana dos anos completos
    sem = inc[(inc["nivel"] == "UF_SEMANA") & (inc["ano_analise"] < ANO_CORRENTE)]
    if len(sem):
        fig, ax = plt.subplots(figsize=(7.2, 4.2))
        positivos = False
        for a in disponiveis:
            d = sem[(sem["agravo"] == a) & sem["coef_incidencia_100mil"].notna()].groupby("semana")["coef_incidencia_100mil"]
            med = d.median()
            if med.empty:
                print(f"[G4] {a}: sem incidência semanal (população ausente?); fora do gráfico.")
                continue
            positivos = positivos or bool((med > 0).any())
            ax.plot(med.index, med.values, color=COR_AGRAVO.get(a), label=NOME_AGRAVO.get(a, a))
            ax.fill_between(med.index, d.quantile(0.25).values, d.quantile(0.75).values,
                            color=COR_AGRAVO.get(a), alpha=0.15, linewidth=0)
        # escala log só quando há valores positivos (senão o matplotlib dá erro)
        if positivos:
            ax.set_yscale("log")
        ax.set_xlabel("Semana epidemiológica")
        ax.set_ylabel("Incidência semanal por 100 mil" + (" (escala log)" if positivos else ""))
        ax.set_title(f"Sazonalidade – mediana e IQR de {ANO_INICIO}–{ANO_CORRENTE - 1}", loc="left")
        ax.legend()
        fig.tight_layout()
        salvar_fig(fig, "G4_sazonalidade")

        # Correlação de Spearman entre as séries semanais (mesmo ano e semana)
        wide = sem.pivot_table(index=["ano_analise", "semana"], columns="agravo",
                               values="coef_incidencia_100mil")
        cor = []
        for i, a in enumerate(wide.columns):
            for b in wide.columns[i + 1:]:
                par = wide[[a, b]].dropna()
                if len(par) > 3:
                    rho, p = stats.spearmanr(par[a], par[b])
                    cor.append({"agravo_a": a, "agravo_b": b, "semanas": len(par),
                                "rho_spearman": float(rho), "p": float(p)})
        if cor:
            salvar(pd.DataFrame(cor).round(4), "G5_correlacao_series_semanais")

# COMMAND ----------

# DBTITLE 1,G. Comparação entre doenças: perfil sexo x faixa etária
ORDEM_FAIXAS = ["Menor de 1 ano", "01-04 anos", "05-09 anos", "10-19 anos", "20-29 anos", "30-39 anos",
                "40-49 anos", "50-59 anos", "60-69 anos", "70-79 anos", "80 anos ou mais"]
perfis = []
for a in disponiveis:
    t = f"{CATALOG}.{a}_{UF.lower()}.gold_{a}_perfil"
    if tabela_existe(t):
        perfis.append(
            spark.table(t).filter(F.col("ano_analise") >= ANO_INICIO)
            .groupBy("sexo_nome", "faixa_etaria").agg(F.sum("casos_provaveis").alias("casos_provaveis"))
            .toPandas().assign(agravo=a)
        )
if perfis:
    perfil = concat_seguro(perfis, ignore_index=True)
    perfil = perfil[perfil["faixa_etaria"].isin(ORDEM_FAIXAS) & perfil["sexo_nome"].isin(["Feminino", "Masculino"])]
    perfil["pct_do_agravo"] = perfil["casos_provaveis"] / perfil.groupby("agravo")["casos_provaveis"].transform("sum") * 100
    salvar(perfil.sort_values(["agravo", "sexo_nome", "faixa_etaria"]), "G6_perfil_sexo_faixa")

    # Distribuição etária e por sexo difere entre os agravos? (qui-quadrado)
    testes = []
    if perfil["agravo"].nunique() >= 2:
        faixa = perfil.pivot_table(index="agravo", columns="faixa_etaria", values="casos_provaveis", aggfunc="sum").fillna(0)
        testes.append({"variavel": "faixa_etaria", **cramer_v(faixa.values)})
        sx = perfil.pivot_table(index="agravo", columns="sexo_nome", values="casos_provaveis", aggfunc="sum").fillna(0)
        testes.append({"variavel": "sexo", **cramer_v(sx.values)})
        salvar(pd.DataFrame(testes), "G7_perfil_qui_quadrado")
        print("Com milhões de casos quase toda diferença é 'significativa': interprete pelo V de Cramér\n"
              "(~0,1 pequeno, ~0,3 médio, ~0,5 grande).")

    vmax = perfil["pct_do_agravo"].max()
    for a, g in perfil.groupby("agravo"):
        tab = g.pivot_table(index="faixa_etaria", columns="sexo_nome", values="pct_do_agravo").reindex(ORDEM_FAIXAS)
        fig = heatmap(tab.values, list(tab.index), list(tab.columns),
                      f"{NOME_AGRAVO.get(a, a)} – % dos casos prováveis ({ANO_INICIO}+)", "% dos casos do agravo",
                      vmax=vmax, anotar=True, formato="{:.1f}")
        salvar_fig(fig, f"G8_heatmap_sexo_faixa_{a}")

# COMMAND ----------

# DBTITLE 1,H. Heatmap município x semana (incidência)
t_inc = f"{CATALOG}.{SCHEMA}.gold_{AGRAVO}_incidencia"
if tabela_existe(t_inc):
    _ano_w = dbutils.widgets.get("ano_heatmap").strip()
    ANO_HEATMAP = int(_ano_w) if _ano_w.isdigit() else ANO_CORRENTE - 1
    ms = (
        spark.table(t_inc)
        .filter((F.col("nivel") == "MUNICIPIO_SEMANA") & (F.col("ano_analise") == ANO_HEATMAP)
                & (F.col("populacao") >= POP_MIN_HEATMAP))
        .toPandas()
    )
    if ms.empty:
        print(f"Sem dados municipais semanais para {ANO_HEATMAP}.")
    else:
        anual_mun = ms.groupby(["codigo", "nome"]).agg(casos=("casos_provaveis", "sum"), pop=("populacao", "max"))
        anual_mun["incidencia_anual"] = anual_mun["casos"] / anual_mun["pop"] * 1e5
        top = anual_mun.sort_values("incidencia_anual", ascending=False).head(30)
        salvar(top.reset_index().round(2), "H1_top30_municipios_incidencia")
        sel = ms.merge(top.reset_index()[["codigo"]], on="codigo")
        tab = sel.pivot_table(index="nome", columns="semana", values="coef_incidencia_100mil").fillna(0)
        tab = tab.reindex(top.reset_index()["nome"])
        fig = heatmap(tab.values, list(tab.index), list(tab.columns),
                      f"{NOME_AGRAVO[AGRAVO]} {ANO_HEATMAP} – 30 municípios de maior incidência "
                      f"(pop. ≥ {POP_MIN_HEATMAP:,})".replace(",", "."),
                      "Casos prováveis por 100 mil na semana", rotulo_x="Semana epidemiológica",
                      vmax=(float(np.nanquantile(tab.values, 0.98)) or None) if tab.size else None)
        salvar_fig(fig, f"H2_heatmap_municipio_semana_{AGRAVO}_{ANO_HEATMAP}")

# COMMAND ----------

# DBTITLE 1,H. Mapa coroplético de incidência anual (classes do Ministério da Saúde)
# Classes de incidência anual de casos prováveis por 100 mil hab.:
#   baixa < 100, média 100–299, alta >= 300 (mais "sem casos prováveis").
# A malha municipal vem da API de malhas do IBGE (GeoJSON). Precisa de geopandas;
# a célula tenta instalar e, se não conseguir, só avisa.
if GERAR_MAPA and tabela_existe(t_inc):
    try:
        try:
            import geopandas as gpd
        except ImportError:
            import subprocess, sys
            subprocess.run([sys.executable, "-m", "pip", "install", "-q", "geopandas"], check=True)
            import geopandas as gpd
        import requests
        from matplotlib.patches import Patch

        url_malha = (
            f"https://servicodados.ibge.gov.br/api/v3/malhas/estados/{UF_CODIGO[UF]}"
            "?formato=application/vnd.geo+json&qualidade=minima&intrarregiao=municipio"
        )
        malha = gpd.GeoDataFrame.from_features(requests.get(url_malha, timeout=120).json()["features"])
        malha["codigo"] = malha["codarea"].astype(str).str[:6]

        ma = (
            spark.table(t_inc)
            .filter((F.col("nivel") == "MUNICIPIO_ANO") & (F.col("ano_analise") >= ANO_INICIO))
            .select("ano_analise", "codigo", "coef_incidencia_100mil", "casos_provaveis")
            .toPandas()
        )
        CLASSES = [("Sem casos", "#e4e3df"), ("Baixa (< 100)", "#86b6ef"),
                   ("Média (100–299)", "#2a78d6"), ("Alta (≥ 300)", "#104281")]

        def classe(v, casos):
            if pd.isna(v):
                return None
            if casos == 0:
                return 0
            return 1 if v < 100 else (2 if v < 300 else 3)

        anos = sorted(ma["ano_analise"].unique())
        colunas = min(3, len(anos))
        linhas_f = math.ceil(len(anos) / colunas)
        fig, eixos = plt.subplots(linhas_f, colunas, figsize=(4.4 * colunas, 4.0 * linhas_f), squeeze=False)
        resumo = []
        for k, ano in enumerate(anos):
            ax = eixos[k // colunas][k % colunas]
            d = ma[ma["ano_analise"] == ano].copy()
            d["classe"] = [classe(v, c) for v, c in zip(d["coef_incidencia_100mil"], d["casos_provaveis"])]
            g = malha.merge(d, on="codigo", how="left")
            g["cor"] = g["classe"].map(lambda c: CLASSES[int(c)][1] if pd.notna(c) else "#ffffff")
            g.plot(color=g["cor"], edgecolor=SUPERFICIE, linewidth=0.15, ax=ax)
            ax.set_axis_off()
            ax.set_title(f"{ano}{' (parcial)' if ano >= ANO_CORRENTE else ''}", loc="left")
            for i, (nome, _) in enumerate(CLASSES):
                resumo.append({"ano": int(ano), "classe": nome, "municipios": int((g["classe"] == i).sum())})
        for k in range(len(anos), linhas_f * colunas):
            eixos[k // colunas][k % colunas].axis("off")
        fig.legend(handles=[Patch(facecolor=c, label=n) for n, c in CLASSES], loc="lower center",
                   ncol=4, frameon=False)
        fig.suptitle(f"{NOME_AGRAVO[AGRAVO]} – incidência anual por município ({UF})", x=0.01, ha="left",
                     fontweight="bold")
        fig.tight_layout(rect=(0, 0.06, 1, 0.96))
        salvar_fig(fig, f"H3_mapa_incidencia_{AGRAVO}")
        salvar(pd.DataFrame(resumo), "H4_municipios_por_classe_incidencia")
    except Exception as e:
        print(f"[MAPA] Não foi possível gerar o mapa: {str(e)[:300]}")

# COMMAND ----------

# DBTITLE 1,I. Recursos computacionais: speedup e eficiência por tamanho de cluster
EXP_RECURSOS = dbutils.widgets.get("experimento_recursos").strip()


def ic_razao_medianas(a, b, B=5000, semente=SEMENTE):
    """IC bootstrap de mediana(a) / mediana(b), reamostrando os dois grupos."""
    a, b = np.asarray(a, float), np.asarray(b, float)
    rng = np.random.default_rng(semente)
    ma = np.median(a[rng.integers(0, len(a), size=(B, len(a)))], axis=1)
    mb = np.median(b[rng.integers(0, len(b), size=(B, len(b)))], axis=1)
    return tuple(float(v) for v in np.quantile(ma / mb, [0.025, 0.975]))


rec = tempos_long[(tempos_long["experimento"] == EXP_RECURSOS)
                  & (tempos_long["camada"] == "TOTAL_processamento")].copy() if len(tempos_long) else pd.DataFrame()
if rec.empty:
    print(f"Sem execuções do experimento {EXP_RECURSOS!r} (plano 'recursos' do notebook 02).")
else:
    rec["workers"] = rec["configuracao"].str.extract(r"workers_(\d+)")[0].astype(int)
    # nós que processam: com 0 workers (nó único) o próprio driver processa
    rec["nos"] = rec["workers"].clip(lower=1)
    base_w = rec["workers"].min()
    base = rec.loc[rec["workers"] == base_w, "duracao_segundos"].values
    linhas_rec = []
    for (conf, w, nos), g in rec.groupby(["configuracao", "workers", "nos"]):
        sp = float(np.median(base) / np.median(g["duracao_segundos"]))
        inf, sup = ic_razao_medianas(base, g["duracao_segundos"].values, B)
        nos_base = max(base_w, 1)
        linhas_rec.append({
            "configuracao": conf, "workers": int(w), "nos_processando": int(nos), "n": len(g),
            "mediana_s": float(np.median(g["duracao_segundos"])), "speedup": sp,
            "speedup_ic95_inf": inf, "speedup_ic95_sup": sup,
            "eficiencia": sp / (nos / nos_base),
        })
    tab_rec = pd.DataFrame(linhas_rec).sort_values("workers").round(3)
    salvar(tab_rec, "I1_speedup_eficiencia")

    fig, ax = plt.subplots(figsize=(6.2, 4.2))
    ax.plot(tab_rec["nos_processando"], tab_rec["nos_processando"] / tab_rec["nos_processando"].min(),
            color=NEUTRO, linewidth=1.5, linestyle="--", label="ideal (linear)")
    ax.errorbar(tab_rec["nos_processando"], tab_rec["speedup"],
                yerr=[tab_rec["speedup"] - tab_rec["speedup_ic95_inf"], tab_rec["speedup_ic95_sup"] - tab_rec["speedup"]],
                color=CATEGORICA[0], marker="o", markersize=7, capsize=3, label="medido (IC 95%)")
    ax.set_xlabel("Nós processando (0 workers = nó único)")
    ax.set_ylabel(f"Speedup em relação a {base_w} worker(s)")
    ax.set_title("Escalabilidade forte – tempo de processamento", loc="left")
    ax.legend()
    fig.tight_layout()
    salvar_fig(fig, "I2_speedup")

# COMMAND ----------

# DBTITLE 1,J. Custo em DBU/US$ e economia da detecção de mudança na fonte
EXP_CUSTO = dbutils.widgets.get("experimento_custo").strip()
HORIZONTE = int(dbutils.widgets.get("horizonte_dias") or 365)
_aps = dbutils.widgets.get("atualizacoes_por_semana").strip()
_dbu_h = dbutils.widgets.get("dbu_por_hora").strip()
_preco = dbutils.widgets.get("preco_dbu_usd").strip()

# --- 1) Taxa de atualização da fonte observada (versões distintas de cada ano) ---
taxa_obs, origem_taxa = None, "assumida: 1 atualização por semana"
t_manif = f"{CATALOG}.dengue_mg.source_manifest"
if tabela_existe(t_manif):
    mf = spark.table(t_manif).groupBy("year", "sha256").agg(F.min("downloaded_at").alias("primeira_vez")).toPandas()
    linhas_taxa = []
    for ano, g in mf.groupby("year"):
        g = g.sort_values("primeira_vez")
        if len(g) >= 2:
            dias = (g["primeira_vez"].max() - g["primeira_vez"].min()).total_seconds() / 86400
            if dias > 0:
                linhas_taxa.append({"ano_arquivo": int(ano), "versoes": len(g), "periodo_dias": round(dias, 1),
                                    "atualizacoes_por_semana": round((len(g) - 1) / dias * 7, 3)})
    if linhas_taxa:
        tx = pd.DataFrame(linhas_taxa)
        salvar(tx, "J0_frequencia_atualizacao_fonte")
        ano_corr = tx.loc[tx["ano_arquivo"] == tx["ano_arquivo"].max()].iloc[0]
        taxa_obs = float(ano_corr["atualizacoes_por_semana"])
        origem_taxa = f"observada no manifesto (arquivo {int(ano_corr['ano_arquivo'])})"
TAXA = float(_aps) if _aps else (taxa_obs if taxa_obs else 1.0)
if _aps:
    origem_taxa = "informada no widget"
print(f"Atualizações da fonte por semana: {TAXA:.3f} ({origem_taxa}).")
print("Observação: a taxa medida no manifesto depende de quantas vezes o pipeline rodou; com\n"
      "execuções diárias ela mede bem uma fonte publicada semanalmente.")

# --- 2) DBU por hora e preço (system.billing, quando o workspace permite) ---
dbu_h, preco = (float(_dbu_h) if _dbu_h else None), (float(_preco) if _preco else None)
try:
    if len(tempos_long) and (dbu_h is None or preco is None):
        ini = pd.to_datetime(spark.table(f"{METRICAS}.pipeline_metrics").agg(F.min("executado_em")).first()[0]).date()
        uso = spark.sql(f"""
            SELECT u.sku_name, sum(u.usage_quantity) AS dbus,
                   avg(p.pricing.default) AS preco_usd_por_dbu
            FROM system.billing.usage u
            LEFT JOIN system.billing.list_prices p
              ON p.sku_name = u.sku_name AND u.usage_end_time >= p.price_start_time
             AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
            WHERE u.usage_date >= DATE'{ini}'
              AND (u.usage_metadata.notebook_path LIKE '%01_pipeline_arboviroses%'
                   OR u.usage_metadata.job_name LIKE 'arboviroses_%')
            GROUP BY u.sku_name""").toPandas()
        if len(uso):
            salvar(uso, "J1_consumo_dbu_system_billing")
            horas_medidas = tempos_long.loc[tempos_long["camada"] == "TOTAL_execucao", "duracao_segundos"].sum() / 3600
            if dbu_h is None and horas_medidas > 0:
                dbu_h = float(uso["dbus"].sum() / horas_medidas)
                print(f"DBU por hora de pipeline (medido): {dbu_h:.2f}")
            if preco is None and uso["preco_usd_por_dbu"].notna().any():
                preco = float(np.average(uso["preco_usd_por_dbu"].fillna(0), weights=uso["dbus"]))
                print(f"Preço médio de tabela: US$ {preco:.3f}/DBU")
except Exception as e:
    print(f"system.billing indisponível neste workspace ({str(e)[:120]}). Informe dbu_por_hora e preco_dbu_usd "
          "nos widgets para converter horas em US$.")

# --- 3) Cenários: reprocessar sempre x detectar mudança ---
custo_tl = tempos_long[(tempos_long["experimento"] == EXP_CUSTO) & (tempos_long["camada"] == "TOTAL_execucao")] \
    if len(tempos_long) else pd.DataFrame()
necessarias = ["verificacao_sem_mudanca", "incremental_1_ano", "completo_forcado"]
amostras, origem_amostras = {}, {}
for c in necessarias:
    v = custo_tl.loc[custo_tl["configuracao"] == c, "duracao_segundos"].values if len(custo_tl) else np.array([])
    if len(v):
        amostras[c], origem_amostras[c] = v, f"experimento {EXP_CUSTO}"

# Complemento com execuções de PRODUÇÃO já registradas (agendamento normal do
# pipeline), quando o experimento não tiver alguma configuração: v10 em
# arboviroses_metricas.pipeline_metrics e versões antigas em dengue_mg.pipeline_metrics.
_mapa_modo = {"verificacao_sem_mudanca": "sem_atualizacao", "incremental_1_ano": "incremental",
              "completo_forcado": "completo"}
for t_hist, rotulo in [(f"{METRICAS}.pipeline_metrics", "execuções de produção (v10)"),
                       (f"{CATALOG}.dengue_mg.pipeline_metrics", "execuções de produção (versões anteriores)")]:
    if all(c in amostras for c in necessarias) or not tabela_existe(t_hist):
        continue
    h = spark.table(t_hist)
    if "experimento" in h.columns:
        h = h.filter(F.col("experimento").isNull() | (F.col("experimento") == ""))
    if "schema_analise" in h.columns:
        h = h.filter(F.col("schema_analise") == "dengue_mg")
    h = h.toPandas()
    if h.empty or "modo_execucao" not in h.columns:
        continue
    por_run = h.groupby("run_id").agg(segundos=("duracao_segundos", "sum"), modo=("modo_execucao", "first"))
    for c in necessarias:
        if c not in amostras:
            v = por_run.loc[por_run["modo"] == _mapa_modo[c], "segundos"].values
            if len(v):
                amostras[c], origem_amostras[c] = v, rotulo
if amostras:
    salvar(pd.DataFrame([{"configuracao": c, "origem": origem_amostras[c], "n": len(v),
                          "mediana_s": float(np.median(v))} for c, v in amostras.items()]),
           "J1b_tempos_usados_no_cenario")
faltam = [c for c in necessarias if c not in amostras]
if faltam:
    print(f"Faltam tempos para {faltam}: rode o plano custo_modos (ao menos essas configurações).")
else:
    FREQ = {"horária": 24.0, "diária": 1.0, "semanal": 1 / 7}
    rng = np.random.default_rng(SEMENTE)

    def totais(med):
        out = {}
        for nome, por_dia in FREQ.items():
            n_exec = HORIZONTE * por_dia
            u = min(n_exec, HORIZONTE / 7 * TAXA)  # execuções que encontram fonte nova
            out[(nome, "sempre_reprocessar_tudo")] = n_exec * med["completo_forcado"]
            out[(nome, "deteccao_mudanca_incremental")] = (n_exec - u) * med["verificacao_sem_mudanca"] + u * med["incremental_1_ano"]
            out[(nome, "deteccao_mudanca_completo")] = (n_exec - u) * med["verificacao_sem_mudanca"] + u * med["completo_forcado"]
        return out

    ponto = totais({c: float(np.median(v)) for c, v in amostras.items()})
    boot = [totais({c: float(np.median(v[rng.integers(0, len(v), len(v))])) for c, v in amostras.items()})
            for _ in range(min(B, 2000))]
    linhas_c = []
    for (freq, estr), seg in ponto.items():
        dist = np.array([b[(freq, estr)] for b in boot]) / 3600
        ref = np.array([b[(freq, "sempre_reprocessar_tudo")] for b in boot])
        econ = 1 - np.array([b[(freq, estr)] for b in boot]) / ref
        lin = {
            "frequencia": freq, "estrategia": estr, "horizonte_dias": HORIZONTE,
            "atualizacoes_por_semana": TAXA, "horas": seg / 3600,
            "horas_ic95_inf": np.quantile(dist, 0.025), "horas_ic95_sup": np.quantile(dist, 0.975),
            "economia_pct": (1 - seg / ponto[(freq, "sempre_reprocessar_tudo")]) * 100,
            "economia_ic95_inf": np.quantile(econ, 0.025) * 100, "economia_ic95_sup": np.quantile(econ, 0.975) * 100,
        }
        if dbu_h and preco:
            lin["custo_usd"] = seg / 3600 * dbu_h * preco
        linhas_c.append(lin)
    tab_c = pd.DataFrame(linhas_c).round(3)
    salvar(tab_c, "J2_cenarios_custo_frequencia")

    fig, ax = plt.subplots(figsize=(7.2, 4.2))
    estrategias = ["sempre_reprocessar_tudo", "deteccao_mudanca_completo", "deteccao_mudanca_incremental"]
    rot = {"sempre_reprocessar_tudo": "Reprocessar tudo sempre", "deteccao_mudanca_completo": "Detecção + completo",
           "deteccao_mudanca_incremental": "Detecção + incremental"}
    freqs = list(FREQ)
    larg = 0.26
    for i, e in enumerate(estrategias):
        d = tab_c[tab_c["estrategia"] == e].set_index("frequencia").reindex(freqs)
        x = np.arange(len(freqs)) + (i - 1) * larg
        ax.bar(x, d["horas"], width=larg * 0.92, color=CATEGORICA[i], label=rot[e])
        ax.errorbar(x, d["horas"], yerr=[d["horas"] - d["horas_ic95_inf"], d["horas_ic95_sup"] - d["horas"]],
                    fmt="none", ecolor=TINTA_2, elinewidth=1, capsize=2)
    ax.set_yscale("log")
    ax.set_xticks(np.arange(len(freqs)))
    ax.set_xticklabels([f"Execução {f}" for f in freqs])
    ax.set_ylabel(f"Horas de compute em {HORIZONTE} dias (escala log)")
    ax.set_title(f"Custo por estratégia – fonte atualizada {TAXA:.2f}x por semana", loc="left")
    ax.grid(axis="x", visible=False)
    ax.legend(loc="upper left", bbox_to_anchor=(1.0, 1.0))
    fig.tight_layout()
    salvar_fig(fig, "J3_cenarios_custo")

# COMMAND ----------

# DBTITLE 1,K. Auditabilidade: resumo dos testes do notebook 04
t_aud = f"{METRICAS}.testes_auditabilidade"
if not tabela_existe(t_aud):
    print("Sem testes de auditabilidade: rode o notebook 04.")
else:
    aud = spark.table(t_aud).toPandas()
    ultima = aud["bateria"].max()
    aud = aud[aud["bateria"] == ultima]
    resumo = aud.pivot_table(index="teste", columns="resultado", values="caso", aggfunc="count", fill_value=0).reset_index()
    salvar(resumo, "K1_auditabilidade_resumo")
    salvar(aud[["teste", "caso", "resultado", "detalhe"]].sort_values(["teste", "caso"]), "K2_auditabilidade_casos",
           mostrar=False)
    print(f"Bateria {ultima}: {len(aud)} casos; falhas: {(aud['resultado'] == 'FALHOU').sum()}")

# COMMAND ----------

# DBTITLE 1,L. Linha de base: pandas x DuckDB x Spark na mesma carga
EXP_LB = dbutils.widgets.get("experimento_linha_base").strip()
t_lb = f"{METRICAS}.linha_de_base"
if not tabela_existe(t_lb):
    print("Sem linha de base: rode o notebook 05.")
else:
    _exps_lb = [e.strip() for e in EXP_LB.split(",") if e.strip()]
    lb = spark.table(t_lb).filter(F.col("experimento").isin(_exps_lb) & ~F.col("aquecimento")).toPandas()
    if lb.empty:
        print(f"Nenhuma execução para {EXP_LB!r}.")
    else:
        salvar(tabela_descritiva(lb, ["n_arquivos", "motor"], "duracao_segundos", B), "L1_linha_de_base_descritiva")
        if lb["n_arquivos"].nunique() >= 2:
            # Escalabilidade por volume (vários experimentos com anos diferentes)
            aj_lb = [{"motor": m, **ajuste_escalabilidade(g["tamanho_csv_mb"], g["duracao_segundos"])}
                     for m, g in lb.groupby("motor")]
            salvar(pd.DataFrame(aj_lb).round(4), "L1b_linha_de_base_escalabilidade")
            fig, ax = plt.subplots(figsize=(6.4, 4.2))
            for i, (m, g) in enumerate(lb.groupby("motor")):
                med = g.groupby("tamanho_csv_mb")["duracao_segundos"].median()
                ax.scatter(g["tamanho_csv_mb"] / 1000, g["duracao_segundos"], s=14, color=CATEGORICA[i], alpha=0.5,
                           linewidths=0)
                ax.plot(med.index / 1000, med.values, color=CATEGORICA[i], marker="o", label=m)
            ax.set_xlabel("Volume de CSV lido (GB)")
            ax.set_ylabel("Tempo (s)")
            ax.set_title("Escalabilidade por volume – mesma carga, três motores", loc="left")
            ax.legend()
            fig.tight_layout()
            salvar_fig(fig, "L1c_linha_de_base_escalabilidade")
        lb = lb[lb["n_arquivos"] == lb["n_arquivos"].max()]  # comparação entre motores no maior volume
        glob, pares = comparar_grupos(lb, "motor", "duracao_segundos")
        if glob:
            salvar(pd.DataFrame([glob]), "L2_linha_de_base_kruskal")
            salvar(pares, "L3_linha_de_base_pares")
        conc = lb.groupby("motor")["impressao_resultado"].agg(lambda v: ",".join(sorted(set(v)))).reset_index()
        conc["mesmo_resultado_dos_outros_motores"] = conc["impressao_resultado"].nunique() == 1
        salvar(conc, "L4_linha_de_base_concordancia")
        lb["vazao_mb_por_s"] = lb["tamanho_csv_mb"] / lb["duracao_segundos"]
        salvar(tabela_descritiva(lb, ["motor"], "vazao_mb_por_s", B), "L5_linha_de_base_vazao")
        fig = boxplot_por_grupo(lb, "motor", "duracao_segundos", titulo="Mesma carga em três motores")
        salvar_fig(fig, "L6_linha_de_base")

# COMMAND ----------

# DBTITLE 1,Arquivos gerados
print(f"{len(SALVOS)} arquivos em {OUT_DIR}:")
for c in SALVOS:
    print("  ", os.path.basename(c))