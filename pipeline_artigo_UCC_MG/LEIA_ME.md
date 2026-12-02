# Pipeline do artigo IEEE UCC 2026 – dengue em Minas Gerais (+ chikungunya e zika)

Estes são os notebooks que geraram os números do artigo curto aceito no IEEE UCC 2026:

*A Scalable and Auditable Cloud-Based ETL Pipeline Architecture for Epidemiological Surveillance: A Case Study of Dengue Notifications in Minas Gerais, Brazil*

Os notebooks 01 a 05 são as suas versões, as mesmas que rodaram no Databricks e produziram os resultados.

## Notebooks

| # | Notebook | Para que serve | Números do artigo |
|---|---|---|---|
| 00 | `00_liberar_espaco_tabelas` | Apaga schemas de teste quando aparece o erro de limite de 500 tabelas (`QUOTA_EXCEEDED`). Rode primeiro com `modo = listar`, depois com `modo = apagar_sugeridos`. | – |
| 01 | `01_pipeline_arboviroses` | O pipeline: extração com detecção de mudança (ETag, Last-Modified, SHA-256), Bronze, Silver, Gold (15 produtos), qualidade, linhagem e métricas. Use `uf = MG` e `agravo = dengue`. | 11.708.291 registros na Bronze, 2.383.397 na Silver (redução de 79,64%), incidência, óbitos, perfil, 122/133 testes aprovados, oportunidade e nowcast |
| 02 | `02_executar_experimentos` | Execuções repetidas, em ordem sorteada, dos modos sem mudança, incremental e completo. | 9,5 / 442,1 / 561,3 s |
| 03 | `03_analise_estatistica` | Estatística das repetições: mediana, Kruskal-Wallis, Holm, economia anual e nowcast. | 96,6% de economia no agendamento diário, nowcast de 88% para 72% |
| 04 | `04_testes_auditabilidade` | Testes de auditabilidade e linhagem. | Seção de auditabilidade |
| 05 | `05_linha_de_base` | As mesmas regras em Spark, DuckDB e pandas. | Resultados idênticos nos três motores |
| 09 | `09_extrair_chikungunya_zika_mg` | Chikungunya e zika em MG, com as mesmas regras, numa versão leve: não depende do 01 e não cria tabelas. Gera um zip com os resultados. | Chikungunya: 166.673 casos prováveis e 781,7 por 100 mil em 2024. Zika abaixo de 1 por 100 mil. Em 2026, 2,3% abaixo do painel oficial |

## Como rodar

1. No Databricks, abra **Workspace** › sua pasta › **Import** › **File** e envie os `.py`, todos na **mesma pasta**.
2. Se aparecer o erro de 500 tabelas, rode antes o **00**.
3. Para a dengue, rode o **01** com `uf = MG` e `agravo = dengue`. Depois rode o 02, o 03, o 04 e o 05, se quiser refazer os experimentos.
4. Para chikungunya e zika, rode só o **09**, com **Run all**.
5. Os resultados ficam em **Catalog › workspace › arboviroses_metricas › arquivos**: nos três pontinhos ao lado do arquivo, clique em **Download**.
