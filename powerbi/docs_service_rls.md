# Documentação Power BI: Modelo Semântico (`.pbip`), Montagem Visual, Service e RLS

Este diretório contém o **Power BI Project (`painel_pcm.pbip`)** versionado integralmente em texto (**TMDL — Tabular Model Definition Language**), permitindo rastrear relacionamentos, código Power Query (M), medidas DAX e regras de Row-Level Security (RLS) via Git e Pull Requests.

---

## 1. Estrutura Versionada no Git

```text
powerbi/
├── painel_pcm.pbip                          # Arquivo raiz do Power BI Project (abra este arquivo!)
├── tema_industrial_pcm.json                 # Tema visual corporativo de Confiabilidade Industrial
├── docs_service_rls.md                      # Este manual de arquitetura BI, Service, Refresh e RLS
├── painel_pcm.Report/
│   ├── definition.pbir                      # Vínculo relativo com ../painel_pcm.SemanticModel
│   └── report.json                          # Relatório pré-estruturado com as 3 páginas oficiais
└── painel_pcm.SemanticModel/
    ├── definition.pbism                     # Manifesto do modelo semântico v4.0
    └── definition/                          # Código-fonte TMDL validado pelo motor Tabular (TOM)
        ├── database.tmdl
        ├── model.tmdl
        ├── expressions.tmdl                 # 6 parâmetros M (Databricks vs. Local Parquet)
        ├── relationships.tmdl               # 4 relacionamentos Star Schema 1:N (direção única)
        ├── roles/
        │   ├── Gerente_Planta_Norte.tmdl
        │   ├── Gerente_Planta_Sul.tmdl
        │   └── Gerente_Utilidades.tmdl
        └── tables/
            ├── _Medidas_PCM.tmdl            # 30 medidas DAX organizadas em 4 pastas
            ├── dim_calendario.tmdl          # Marcada como Tabela de Data oficial
            ├── dim_equipamento.tmdl         # Ordenação customizada Criticidade A -> B -> C
            ├── fato_ordens_manutencao.tmdl
            └── fato_custos_manutencao.tmdl
```

---

## 2. Como Abrir e Conectar os Dados no Power BI Desktop

1. No **Power BI Desktop**, habilite (se ainda não estiver ativo) em *Arquivo → Opções e configurações → Opções → Recursos de visualização*:
   - **Opção de salvar projeto do Power BI (`.pbip`)**
   - **Formato de modelo semântico TMDL**
2. Dê duplo clique em [`powerbi/painel_pcm.pbip`](painel_pcm.pbip).
3. **Escolha do Modo de Conexão (Parâmetro `ModoFonteDados` em *Transformar dados → Editar parâmetros*)**:
   - **`DATABRICKS` (Padrão — Nuvem ao Vivo):** Conecta via `Databricks.Catalogs` preservando *Query Folding* diretamente no seu **Serverless Starter Warehouse**:
     - `DatabricksHost`: `dbc-34a2ee01-3d4b.cloud.databricks.com`
     - `DatabricksHttpPath`: `/sql/1.0/warehouses/dcfade4b26faf88d`
     - `DatabricksCatalog`: `workspace` | `DatabricksSchema`: `gold`
     - Na janela de credenciais do Power BI, escolha **Conta Pessoal / OAuth2 (Azure AD / Databricks Login)** ou **Personal Access Token (PAT)**.
   - **`LOCAL_PARQUET` (Contingência Offline Instantânea):** Caso o Warehouse esteja pausado ou você esteja sem internet, altere `ModoFonteDados` para `LOCAL_PARQUET` (após rodar `python src/gold/export_local_gold.py`) e clique em **Atualizar**.
4. **Aplicar o Tema Visual:** Vá na guia **Exibição → Temas → Procurar temas** e selecione [`tema_industrial_pcm.json`](tema_industrial_pcm.json).

---

## 3. Modelagem Star Schema e Mapa das 3 Páginas do Dashboard

### 3.1 Modelo Estrela (`1:N`, Filtro em Direção Única)
```mermaid
flowchart TD
    DE["dim_equipamento (1)"] -->|"sk_equipamento (Single)"| FOM["fato_ordens_manutencao (*)"]
    DC["dim_calendario (1)"] -->|"data -> data_abertura_date (Single)"| FOM
    DE -->|"sk_equipamento (Single)"| FCM["fato_custos_manutencao (*)"]
    DC -->|"data -> data_abertura_date (Single)"| FCM
    MED["_Medidas_PCM (30 Medidas DAX)"]
```

### 3.2 Guia Rápido de Composição Visual (3 Páginas já criadas no `.pbip`)

#### Página 1 — `1. Visão Executiva e Confiabilidade`
- **Segmentadores (Topo):** `dim_calendario[ano]`, `dim_calendario[trimestre]`, `dim_equipamento[area_planta]`, `dim_equipamento[familia]`.
- **4 Cards Principais:**
  1. `[MTBF (h)]`
  2. `[MTTR (h)]`
  3. `[Disponibilidade Física %]`
  4. `[Custo Total Manutenção (R$)]` (com rótulo de referência `[Custo Variação YoY %]` e `[Custo Variação MoM %]`).
- **Gráfico de Linhas e Colunas Agrupadas (Tendência Mensal):**
  - Eixo X: `dim_calendario[ano_mes]` (já ordenado automaticamente por `ano_mes_num`)
  - Colunas: `[Tempo Parada Corretiva (h)]` | Linha eixo secundário: `[Disponibilidade Física %]`.
- **Matriz de Criticidade ABC:**
  - Linhas: `dim_equipamento[criticidade]` (já ordenada A → B → C) e `dim_equipamento[familia]`
  - Valores: `[Total OMs]`, `[Nº Falhas Corretivas]`, `[Tempo Parada Corretiva (h)]`, `[MTBF (h)]`, `[MTTR (h)]`, `[Custo Total Manutenção (R$)]`.

#### Página 2 — `2. Planejamento e Backlog`
- **Cards de PCM:** `[Backlog (Semanas)]`, `[Horas HH em Aberto]`, `[% Manutenção Planejada]`, `[Aderência à Preventiva %]`.
- **Evolução do Backlog em Semanas (Gráfico de Linha/Área):**
  - Eixo X: `dim_calendario[inicio_semana]`
  - Valores: `[Backlog (Semanas)]`, `[Meta Backlog Mín (Semanas)]` (2,0 sem) e `[Meta Backlog Máx (Semanas)]` (4,0 sem).
- **Distribuição de Ordens por Status e Tipo (Barras Empilhadas):**
  - Eixo Y: `fato_ordens_manutencao[status]` | Legenda: `fato_ordens_manutencao[tipo_manutencao]` | Valor: `[Total OMs]`.
- **Medidor / Barra de Aderência Preventiva:** `[Aderência à Preventiva %]` por `dim_equipamento[area_planta]`.

#### Página 3 — `3. Análise de Falhas e Custos` *(Habilitar Drill-through)*
- **Configuração de Drill-through:** Arraste `dim_equipamento[familia]` e `dim_equipamento[tag_equipamento]` para o poço **Drill-through** da página.
- **Gráfico de Pareto de Modos de Falha FMEA (Colunas e Linha):**
  - Eixo X: `fato_ordens_manutencao[descricao_modo_falha]` (filtrar visual onde `[Tempo Parada Corretiva (h)] > 0`)
  - Coluna Y: `[Tempo Parada Corretiva (h)]`
  - Linha Y secundário: `[Parada Corretiva Acumulada Pareto %]` + `[Linha Corte Pareto 80%]`.
- **Comparativo Custo Mão de Obra vs. Peças (Colunas Empilhadas):**
  - Eixo X: `dim_equipamento[familia]` | Valores: `[Custo Mão de Obra (R$)]` e `[Custo Materiais e Peças (R$)]`.
- **Tabela Analítica por Tag de Equipamento (Destaque dos Vilões `BOM-001`, `BOM-002`, `BOM-003`):**
  - Colunas: `dim_equipamento[tag_equipamento]`, `dim_equipamento[descricao]`, `dim_equipamento[criticidade]`, `dim_equipamento[area_planta]`, `[Nº Falhas Corretivas]`, `[Tempo Parada Corretiva (h)]`, `[MTBF (h)]`, `[Custo Total Manutenção (R$)]`.

---

## 4. Governança e Publicação no Power BI Service

### 4.1 Estratégia de Workspaces (`Dev` → `Prod`)
1. **`PCM - Confiabilidade [DEV]`**: Workspace de homologação conectado ao target `dev` do Databricks (`ModoFonteDados = "DATABRICKS"`). Usado para validação de novas medidas DAX com engenheiros de manutenção.
2. **`PCM - Confiabilidade [PROD]`**: Workspace corporativo com *Power BI App* publicado para gerentes de planta, planejadores e diretoria industrial.

### 4.2 Atualização Agendada (*Scheduled Refresh*) e Credenciais Databricks
Como o **Databricks SQL Warehouse** é um serviço SaaS em nuvem pública (HTTPS na porta 443), **não é necessário instalar On-Premises Data Gateway**:
1. No Power BI Service, acesse **Configurações do Modelo Semântico → Parâmetros** e confirme `ModoFonteDados = DATABRICKS`.
2. Em **Credenciais da fonte de dados → Editar credenciais**:
   - **Método Recomendado (Corporativo):** `OAuth2` (autenticação delegada / Service Principal).
   - **Método Alternativo (Token Técnico):** `Key / Personal Access Token (PAT)`, informando usuário `token` e o PAT gerado no Databricks, com nível de privacidade **Organizational**.
3. Em **Atualização (*Refresh*)**:
   - Habilite o agendamento diário para **06:30 BRT** (30 minutos após a janela `06:00 BRT` configurada no job `pcm_medallion_pipeline` em [`databricks.yml`](../databricks.yml)).

---

## 5. Segurança em Nível de Linha (RLS — Row-Level Security)

O modelo semântico já possui **3 funções de segurança (Roles)** nativamente codificadas em TMDL (`powerbi/painel_pcm.SemanticModel/definition/roles/`):

| Role (Função RLS) | Tabela Filtrada | Expressão DAX | Escopo de Visibilidade |
| :--- | :--- | :--- | :--- |
| `Gerente_Planta_Norte` | `dim_equipamento` | `[area_planta] = "Planta Norte - Britagem"` | Apenas ativos, OMs, backlog e custos da Britagem Norte |
| `Gerente_Planta_Sul` | `dim_equipamento` | `[area_planta] = "Planta Sul - Beneficiamento"` | Apenas ativos e OMs do Beneficiamento Sul (inclui `BOM-001..003`) |
| `Gerente_Utilidades` | `dim_equipamento` | `[area_planta] = "Utilidades Centrais"` | Apenas compressores, bombas e motores de Utilidades |

> *Nota:* Usuários da **Diretoria de Operações / Engenharia Corporativa** recebem permissão de visualização no App sem vínculo restritivo de planta (ou em uma role global sem filtro), enxergando 100% do parque industrial.

### Como testar o RLS no Power BI Desktop:
1. Na faixa superior, clique em **Modelagem → Exibir como (*View as*)**.
2. Marque **`Gerente_Planta_Sul`** e clique em **OK**: todos os cards de `MTBF`, `Disponibilidade Física %`, `Backlog (Semanas)` (com capacidade ajustada automaticamente para `320 HH/semana`!) e `Custos` serão recalculados instantaneamente apenas para a *Planta Sul - Beneficiamento*.

### Como atribuir usuários no Power BI Service:
1. No Workspace `PCM - Confiabilidade [PROD]`, clique nos **`...`** ao lado do modelo semântico `painel_pcm` → **Segurança (*Security*)**.
2. Adicione os grupos do Entra ID (Azure AD) ou e-mails dos gerentes em cada Role correspondente e clique em **Salvar**.
