# brazil-fuel-price-analytics
Pipeline de dados com PySpark para integração e análise de preços de combustíveis da ANP e indicadores econômicos do Banco Central.

## Arquitetura

O projeto segue a arquitetura em camadas **Raw → Silver → Gold**.

| Etapa | Status |
|---|---|
| Raw ANP | Concluída |
| Silver ANP | Concluída |
| Banco Central Raw | Concluída |
Banco Central Silver | Concluída |
| Unificação ANP + Banco Central | A fazer |
| Gold (tabelas analíticas) | A fazer |

## Estrutura

```
src/
  baixar_anp.py   # baixa o zip da ANP e extrai o CSV
  raw_anp.py      # lê o CSV e grava a camada Raw em Parquet
  silver_anp.py   # converte tipos e grava a camada Silver em Parquet
```

Os dados (`data/`) e as saídas (`saida/`) não são versionados.

## Como executar

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python src/baixar_anp.py
python src/raw_anp.py
python src/silver_anp.py
```

## Camada Raw: ANP

- **Fonte:** dados abertos da ANP, levantamento de preços de combustíveis (arquivo `ca-2026-01.zip`, janeiro/2026).
- **Volume:** 422.418 linhas e 16 colunas.
- **Formato:** Parquet, em `saida/raw/anp`.
- **Tipos:** todas as colunas como `string`, exatamente como vieram da fonte.
- **Tratamento:** apenas a padronização dos nomes das colunas (minúsculas, sem acentos e espaços, separadas por `_`). Nenhuma regra de negócio é aplicada nesta camada.

Colunas: `regiao_sigla`, `estado_sigla`, `municipio`, `revenda`, `cnpj_da_revenda`, `nome_da_rua`, `numero_rua`, `complemento`, `bairro`, `cep`, `produto`, `data_da_coleta`, `valor_de_venda`, `valor_de_compra`, `unidade_de_medida`, `bandeira`.

## Camada Silver: ANP

Lê o Parquet da Raw, aplica os tipos corretos e grava em `saida/silver/anp`. O número de linhas é preservado (422.418).

| Coluna | Tipo na Silver | Observação |
|---|---|---|
| `regiao_sigla`, `estado_sigla`, `municipio`, `revenda` | string | sem alteração |
| `cnpj_da_revenda`, `cep` | string | mantidos como texto para preservar zeros e pontuação |
| `nome_da_rua`, `complemento`, `bairro` | string | sem alteração |
| `numero_rua` | string | pode ter valores como `Sem número` |
| `produto`, `unidade_de_medida`, `bandeira` | string | padronizada (maiúsculas, sem acentos) |
| `data_da_coleta` | date | convertida de `dd/MM/yyyy` |
| `valor_de_venda` | decimal(10,2) | vírgula decimal trocada por ponto na conversão |
| `valor_de_compra` | decimal(10,2) | ver decisão abaixo |

O Spark armazena decimais com ponto. A vírgula como separador fica para a camada de apresentação.

## Qualidade dos dados (Silver, 02/01 a 29/06/2026)

Total de 422.412 linhas.

| Coluna | Nulos | Leitura |
|---|---|---|
| `data_da_coleta` | 0 | conversão de data sem perdas |
| `valor_de_venda` | 0 | conversão de preço sem perdas |
| `valor_de_compra` | 422.418 (100%) | a fonte não informa o valor de compra |
| `complemento` | 326.259 (~77%) | esperado, a maioria dos postos não tem complemento |
| `bairro` | 728 (~0,2%) | desprezível |
| `numero_rua` | 6 | desprezível |
| demais colunas | 0 | completas |

## Decisão: valor de compra

A ANP não divulga o valor de compra nesta base, e por isso a coluna vem 100% nula. Ela é mantida na Silver para refletir a fonte. No escopo do projeto, o valor de compra será **calculado após a unificação dos dados da ANP com os do Banco Central**, na etapa de integração.

## Próximos passos

- Limpeza da Silver: `trim` nos textos, vazio para nulo e remoção de duplicatas
- Ingestão dos indicadores do Banco Central (Raw e Silver)
- Unificação ANP + Banco Central e cálculo do valor de compra
- Gold: tabelas analíticas de preço por combustível, estado e mês
- Parametrizar o período do download (hoje fixo em janeiro/2026)
