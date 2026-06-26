# Modelo de Indice de Qualidade de Mailing e Contactabilidade

### Brasilseg - Inteligencia de Contactabilidade e Qualidade de Base

**Versao:** 4.0  
**Ultima atualizacao:** 2026-06-26  
**Ambiente:** Databricks / Spark SQL / Delta Lake  
**Fonte principal:** `prd_silver.atendimento.tb_slv_ligacao`  
**Objetivo operacional:** medir a qualidade dos mailings antes ou durante a operacao, priorizando bases com maior chance real de atendimento.

---

## Sumario

1. [Objetivo](#1-objetivo)
2. [Conceito do Modelo](#2-conceito-do-modelo)
3. [Perguntas Respondidas](#3-perguntas-respondidas)
4. [Fonte de Dados](#4-fonte-de-dados)
5. [Regras de Negocio](#5-regras-de-negocio)
6. [Granularidade](#6-granularidade)
7. [Arquitetura Geral](#7-arquitetura-geral)
8. [Score de Contactabilidade Cliente-Telefone](#8-score-de-contactabilidade-cliente-telefone)
9. [Indice de Qualidade de Mailing](#9-indice-de-qualidade-de-mailing)
10. [Componentes do IQM](#10-componentes-do-iqm)
11. [Fine Tuning Estatistico](#11-fine-tuning-estatistico)
12. [Classificacao Operacional](#12-classificacao-operacional)
13. [Campos de Saida](#13-campos-de-saida)
14. [Aplicacao Operacional](#14-aplicacao-operacional)
15. [KPIs de Acompanhamento](#15-kpis-de-acompanhamento)
16. [Machine Learning](#16-machine-learning)
17. [Limitacoes Conhecidas](#17-limitacoes-conhecidas)
18. [Evolucoes Futuras](#18-evolucoes-futuras)
19. [Changelog](#19-changelog)

---

## 1. Objetivo

Este modelo tem como objetivo criar um indicador numerico de **qualidade da base de contato**, medindo a probabilidade de um mailing gerar atendimento efetivo.

A proposta evolui o score original de probabilidade de contato, que respondia:

> Dado este cliente e este telefone, qual a chance de conseguirmos falar com ele?

Para uma visao mais operacional de base:

> Este mailing tem qualidade suficiente para ser acionado pela operacao?

E tambem:

> Este mailing deve ser priorizado, higienizado ou bloqueado?

---

## 2. Conceito do Modelo

O modelo combina dois niveis de analise:

| Nivel | Pergunta | Saida |
|---|---|---|
| Cliente-Telefone | Qual telefone tem maior chance de atendimento? | `score_final` |
| Mailing | A base recebida tem qualidade operacional? | `iqm_score_ajustado` |

O objetivo nao e apenas medir se o cliente atende, mas criar um **crivo de qualidade de base**, considerando:

- Telefones validos
- Historico de atendimento
- CPC
- Fadiga da base
- Duplicidade
- Volume minimo
- Confianca estatistica
- Propensao media dos clientes do mailing

---

## 3. Perguntas Respondidas

### O modelo responde

| Pergunta | Indicador |
|---|---|
| O mailing tem telefones validos? | `pct_telefone_valido` |
| Os clientes possuem ao menos um telefone valido? | `pct_clientes_com_tel_valido` |
| A base esta duplicada? | `pct_duplicidade` |
| A base atende historicamente? | `answer_rate_30d_suav` |
| A base gera CPC? | `cpc_rate_30d_suav` |
| Os clientes estao saturados? | `pct_fadiga_alta` |
| A amostra e confiavel? | `fator_confianca` |
| O mailing e bom para operacao? | `classificacao_mailing` |

### O modelo nao responde

| Nao faz | Motivo |
|---|---|
| Prever venda | O foco e contactabilidade, nao conversao |
| Escolher produto/oferta | Nao ha variavel comercial no modelo |
| Definir melhor horario | O modelo atual nao usa janela horaria |
| Substituir regua de negocio | Serve como apoio de priorizacao |
| Garantir CPC futuro | Usa comportamento historico como proxy |

---

## 4. Fonte de Dados

### Tabela Principal

`prd_silver.atendimento.tb_slv_ligacao`

Esta tabela e usada porque esta no grao correto: **uma linha por ligacao/tentativa**.

| Campo | Descricao |
|---|---|
| `id_ligacao` | Identificador tecnico da ligacao |
| `cd_ligacao` | Codigo da ligacao no Genesys |
| `id_atendimento` | Identificador do atendimento TLV |
| `id_cliente` | Cliente acionado |
| `id_mailing` | Mailing de origem |
| `id_campanha` | Campanha de origem |
| `ds_numero_telefone` | Numero discado |
| `ts_ligacao` | Data/hora da ligacao |
| `nm_conectado` | Indicador textual de conexao |
| `qt_duracao_conectado` | Duracao conectada |
| `id_tipo_processo` | Tipo de processo |
| `id_campo_aux` | Campo auxiliar usado para CPC |

---

## 5. Regras de Negocio

### 5.1 Ligacao conectada

A ligacao e considerada conectada quando:

```sql
UPPER(TRIM(nm_conectado)) IN ('SIM','S','CONECTADO')
```

Essa regra deve ser validada contra os valores reais de `nm_conectado`.

### 5.2 CPC

A ligacao e considerada CPC quando:

```sql
is_conectado = 1
AND id_campo_aux = 2126
```

O campo auxiliar `2126` reproduz a logica antiga da tabela `configuracao_aux`.

### 5.3 Telefone valido

O telefone e considerado valido quando, apos remover caracteres nao numericos, possui 10 ou 11 digitos:

```sql
LENGTH(REGEXP_REPLACE(ds_numero_telefone, '[^0-9]', '')) BETWEEN 10 AND 11
```

---

## 6. Granularidade

O modelo possui duas granularidades principais.

### 6.1 Cliente-Telefone

Usado para calcular propensao de contato:

```text
id_cliente + ds_numero_telefone
```

Cada cliente pode ter multiplos telefones. O modelo identifica o melhor telefone por cliente via ranking.

### 6.2 Mailing

Usado para calcular qualidade da base:

```text
id_mailing
```

Cada linha final da query representa um mailing com seus indicadores de qualidade.

---

## 7. Arquitetura Geral

Fluxo logico:

```text
tb_slv_ligacao
   |
   v
ligacao_30d
   |
   +--> metricas cliente-telefone
   |        |
   |        v
   |   score de contactabilidade
   |        |
   |        v
   |   melhor telefone por cliente
   |
   +--> metricas estruturais do mailing
   |
   +--> metricas de performance 30d
   |
   +--> metricas de fadiga
   |
   v
score_componentes
   |
   v
iqm_final
   |
   v
iqm_tuning
   |
   v
classificacao do mailing
```

---

## 8. Score de Contactabilidade Cliente-Telefone

O score cliente-telefone segue a logica herdada do modelo antigo:

```text
score_final = (0.70 * score_telefone + 0.30 * score_cliente) * 100
```

### Score Telefone

```text
score_telefone =
    60% answer_rate_tel
  + 20% recencia do telefone
  + 20% anti-fadiga do telefone
```

### Score Cliente

```text
score_cliente =
    60% answer_rate_cli
  + 20% recencia global do cliente
  + 20% anti-fadiga global do cliente
```

Esse score e usado dentro do IQM como componente de **potencial da base**.

---

## 9. Indice de Qualidade de Mailing

O IQM mede a qualidade do mailing de 0 a 100.

### Formula recalibrada

```text
IQM bruto =
    25% potencial
  + 25% estrutural
  + 35% performance
  + 15% anti-fadiga
```

A performance recebe maior peso porque representa o comportamento real observado da base.

---

## 10. Componentes do IQM

### 10.1 Potencial

Campo:

```text
comp_potencial
```

Origem:

```text
score_propensao_medio
```

Definicao:

Media do `score_final` dos clientes pertencentes ao mailing, considerando o melhor telefone de cada cliente.

| Valor | Leitura |
|---|---|
| >= 80 | Base com clientes altamente contactaveis |
| 60-79 | Boa propensao |
| 40-59 | Propensao moderada |
| < 40 | Baixa propensao |

### 10.2 Estrutural

Campo:

```text
comp_estrutural
```

Formula:

```text
comp_estrutural =
    50% pct_telefone_valido
  + 30% pct_clientes_com_tel_valido
  + 20% anti-duplicidade
```

| Metrica | Descricao |
|---|---|
| `pct_telefone_valido` | Percentual de registros com telefone valido |
| `pct_clientes_com_tel_valido` | Percentual de clientes com ao menos um telefone valido |
| `pct_duplicidade` | Percentual de duplicidade da base |
| `anti-duplicidade` | `100 - pct_duplicidade` |

### 10.3 Performance

Campo:

```text
comp_performance
```

Formula:

```text
comp_performance =
    70% answer_rate_30d_suav
  + 30% cpc_rate_30d_suav
```

| Metrica | Descricao |
|---|---|
| `answer_rate_30d_suav` | Taxa suavizada de atendimento nos ultimos 30 dias |
| `cpc_rate_30d_suav` | Taxa suavizada de CPC sobre conectadas |

A performance foi priorizada no fine tuning porque mailings pequenos estavam sendo classificados como bons apenas por estrutura e propensao.

### 10.4 Anti-Fadiga

Campo:

```text
comp_fadiga
```

Formula:

```text
comp_fadiga = 100 - pct_fadiga_alta
```

Onde `pct_fadiga_alta` representa o percentual de clientes com 8 ou mais tentativas nos ultimos 30 dias.

| `pct_fadiga_alta` | Leitura |
|---|---|
| 0-10% | Base saudavel |
| 10-25% | Atencao |
| 25-50% | Base pressionada |
| > 50% | Alto risco de saturacao |

---

## 11. Fine Tuning Estatistico

O primeiro teste mostrou mailings com apenas 1 registro sendo classificados como `B - Mailing Bom`.

Exemplo observado:

| total_registros | clientes_unicos | score_propensao | iqm | classe |
|---|---|---|---|---|
| 1 | 1 | 86.8 | 75.38 | B |

Isso indica vies de baixo volume. Para corrigir, foram incluidas tres camadas de ajuste.

### 11.1 Amostra minima

Regra:

```text
Se total_registros < 30:
    classificacao = Z - Amostra Insuficiente
```

Objetivo:

Evitar decisao operacional em mailings pequenos demais para gerar evidencia confiavel.

### 11.2 Fator de confianca

Formula:

```text
fator_confianca = total_registros / (total_registros + 200)
```

| Volume | Fator aproximado |
|---|---|
| 1 | 0.005 |
| 30 | 0.13 |
| 100 | 0.33 |
| 200 | 0.50 |
| 500 | 0.71 |
| 1000 | 0.83 |

### 11.3 IQM ajustado

Formula:

```text
iqm_score_ajustado =
    iqm_score_bruto * (0.4 + 0.6 * fator_confianca)
```

Esse ajuste reduz a nota de bases pequenas sem zerar completamente a avaliacao.

### 11.4 Suavizacao Bayesiana

Para evitar taxas artificiais de 0% ou 100% em baixo volume:

```text
answer_rate_30d_suav =
    (total_answered + 2) / (total_registros + 10) * 100
```

```text
cpc_rate_30d_suav =
    (total_cpc + 1) / (total_answered + 5) * 100
```

Essas formulas funcionam como prior estatistico, estabilizando a leitura.

---

## 12. Classificacao Operacional

A classificacao final usa `iqm_score_ajustado`.

| Faixa | Classificacao | Acao recomendada |
|---|---|---|
| `total_registros < 30` | Z - Amostra Insuficiente | Nao usar para decisao automatica |
| >= 80 | A - Mailing Excelente | Prioridade maxima |
| 60-79 | B - Mailing Bom | Operar com prioridade |
| 40-59 | C - Mailing Regular | Operar com cautela ou segmentar |
| 20-39 | D - Mailing Fraco | Enviar para higienizacao |
| < 20 | E - Mailing Critico | Bloquear ou revisar origem |

---

## 13. Campos de Saida

| Campo | Descricao |
|---|---|
| `id_mailing` | Identificador do mailing |
| `total_registros` | Total de linhas/tentativas do mailing |
| `clientes_unicos` | Clientes distintos |
| `pct_duplicidade` | Percentual estimado de duplicidade |
| `pct_telefone_valido` | Percentual de telefones validos |
| `pct_clientes_com_tel_valido` | Clientes com pelo menos um telefone valido |
| `answer_rate_30d_suav` | Taxa suavizada de atendimento |
| `cpc_rate_30d_suav` | Taxa suavizada de CPC |
| `score_propensao_medio` | Propensao media dos clientes do mailing |
| `pct_fadiga_alta` | Percentual de clientes saturados |
| `comp_potencial` | Componente de propensao |
| `comp_estrutural` | Componente de estrutura da base |
| `comp_performance` | Componente de performance real |
| `comp_fadiga` | Componente anti-fadiga |
| `iqm_score_bruto` | Score antes do ajuste estatistico |
| `fator_confianca` | Confianca pelo volume |
| `iqm_score_ajustado` | Score final ajustado |
| `classificacao_mailing` | Classe operacional final |

---

## 14. Aplicacao Operacional

### Fluxo recomendado

```text
1. Recebimento ou atualizacao do mailing
2. Calculo do IQM
3. Aplicacao do crivo operacional
4. Priorizacao ou bloqueio
5. Operacao da base
6. Medicao do resultado real
7. Recalibracao dos pesos
```

### Crivo sugerido

| Classe | Decisao |
|---|---|
| A | Operar primeiro |
| B | Operar normalmente |
| C | Operar com segmentacao ou limite |
| D | Higienizar antes de operar |
| E | Bloquear ou devolver para revisao |
| Z | Aguardar volume minimo |

---

## 15. KPIs de Acompanhamento

| KPI | Formula | Objetivo |
|---|---|---|
| Hit rate por classe | Conectadas / Tentativas | Validar separacao A/B/C/D/E |
| CPC rate por classe | CPC / Conectadas | Medir qualidade real |
| Lift A vs E | Hit rate A / Hit rate E | Medir poder discriminatorio |
| % mailings Z | Mailings com baixa amostra / total | Controlar granularidade |
| Drift de IQM | IQM atual vs IQM anterior | Detectar queda de qualidade |
| Fadiga media | Media `pct_fadiga_alta` | Evitar saturacao da base |
| Aproveitamento operacional | Atendimentos / registros discados | Medir eficiencia da operacao |

---

## 16. Machine Learning

Nesta versao, o IQM **nao utiliza machine learning supervisionado**.

O projeto utiliza um **modelo estatistico de score e propensao de contactabilidade**, baseado em:

- Regras de negocio
- Historico operacional
- Agregacoes por cliente, telefone e mailing
- Pesos definidos por conhecimento de negocio
- Suavizacao bayesiana
- Ajuste por confianca amostral

Portanto, a definicao tecnicamente mais correta e:

> Modelo estatistico e heuristico de scoring de contactabilidade, preparado para evolucao futura para machine learning supervisionado.

Para evoluir para machine learning, seria necessario incluir:

- Variavel alvo, como `atendeu_7d` ou `cpc_7d`
- Base de treino, validacao e teste
- Algoritmo supervisionado aprendendo os pesos a partir dos dados
- Metricas como AUC, lift por decil, precision, recall e calibration
- Versionamento de modelo e ciclo de retreino

---

## 17. Limitacoes Conhecidas

| Limitacao | Impacto | Mitigacao |
|---|---|---|
| `nm_conectado` depende de padronizacao textual | Pode subcontar conexao | Validar valores distintos |
| CPC via `id_campo_aux = 2126` | Depende da carga correta do campo auxiliar | Validar contra regra TLV original |
| Janela fixa de 30 dias | Pode penalizar campanhas sazonais | Parametrizar janela |
| Baixo volume | Pode gerar leitura instavel | Amostra minima + fator de confianca |
| Nao usa horario | Perde oportunidade de otimizacao temporal | Evoluir com janela horaria |
| Nao usa produto/carteira | Pode misturar perfis comerciais | Segmentar por produto futuramente |
| Nao mede venda | Mede atendimento/contactabilidade | Combinar com modelo comercial |

---

## 18. Evolucoes Futuras

| Evolucao | Beneficio | Complexidade |
|---|---|---|
| Parametrizar janela 7/15/30/60 dias | Flexibilidade operacional | Baixa |
| Calibrar pesos com historico real | Melhor precisao | Media |
| Criar tabela gold diaria com `dt_snapshot` | Historico e dashboards | Baixa |
| Adicionar produto/campanha/carteira | Segmentacao mais fina | Media |
| Incluir horario de maior atendimento | Otimizacao do discador | Alta |
| Monitorar drift por fornecedor/lista | Governanca de qualidade | Media |
| Criar score por fornecedor de mailing | Gestao de SLA de base | Media |
| Integrar com resultado de venda | Score comercial combinado | Alta |
| Treinar modelo ML supervisionado | Ganho preditivo | Alta |

---

## 19. Changelog

| Data | Versao | Alteracao |
|---|---|---|
| 2026-06-26 | 4.0 | Criacao do IQM - Indice de Qualidade de Mailing |
| 2026-06-26 | 4.0 | Migracao conceitual para Databricks/Spark SQL |
| 2026-06-26 | 4.0 | Fonte principal definida como `prd_silver.atendimento.tb_slv_ligacao` |
| 2026-06-26 | 4.0 | Conectado definido via `nm_conectado` |
| 2026-06-26 | 4.0 | CPC definido via `id_campo_aux = 2126` |
| 2026-06-26 | 4.0 | Inclusao de qualidade estrutural da base |
| 2026-06-26 | 4.0 | Inclusao de duplicidade, validade de telefone e fadiga |
| 2026-06-26 | 4.0 | Inclusao de smoothing bayesiano |
| 2026-06-26 | 4.0 | Inclusao de fator de confianca por volume |
| 2026-06-26 | 4.0 | Inclusao da classe `Z - Amostra Insuficiente` |
| 2026-03-10 | 3.2 | Modelo anterior de score cliente-telefone com ranking de melhor telefone |

---

## Resumo Executivo

O modelo v4.0 transforma o score de contactabilidade em um **crivo operacional de qualidade de mailing**.

Ele deixa de olhar apenas para qual telefone discar e passa a responder se a **base recebida e boa o suficiente para ser operada**.

A principal evolucao e o `iqm_score_ajustado`, que combina:

```text
propensao + qualidade estrutural + performance real + anti-fadiga + confianca estatistica
```

Com isso, mailings pequenos ou frageis deixam de ser classificados artificialmente como bons, e a operacao ganha uma regua objetiva para priorizar, higienizar ou bloquear bases.
