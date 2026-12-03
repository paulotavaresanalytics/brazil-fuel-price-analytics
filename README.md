# brazil-fuel-price-analytics
Pipeline de dados com PySpark para integração e análise de preços de combustíveis da ANP e indicadores econômicos do Banco Central.

## Arquitetura

O projeto segue a arquitetura em camadas **Raw → Silver → Gold**.

| Etapa | Status |
|---|---|
| Raw ANP | Concluída |
| Silver ANP | Concluída |
| Banco Central Raw | Concluída |
| Banco Central Silver | Concluída |
| Unificação ANP + Banco Central | Concluída |
| Gold (tabelas analíticas) | Concluída |

## Estrutura

```
src/
  baixar_anp.py   # baixa o zip da ANP e extrai o CSV
  raw_anp.py      # lê o CSV e grava a camada Raw em Parquet
  silver_anp.py   # converte tipos e grava a camada Silver em Parquet
  baixar_bc.py    # baixa a cotação do dólar (BCB, série SGS 1) em JSON
  raw_bc.py       # lê o JSON e grava a camada Raw em Parquet
  silver_bc.py    # converte tipos e cria a coluna mes
  gold.py         # une ANP + dólar (UF x produto x mês)
tests/
  amostra_anp.csv # amostra para exploração
  explorar.py     # script de exploração dos dados
```

Os dados (`data/`) e as saídas (`saida/`) não são versionados.

## Requisitos

- Python 3.14.2
- Java 21 (o Spark roda na JVM)
- Dependências em `requirements.txt`

Para conferir as versões: `python --version` e `java -version`.

## Como executar

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python -m src.baixar_anp
python -m src.raw_anp
python -m src.silver_anp

python -m src.baixar_bc
python -m src.raw_bc
python -m src.silver_bc

python -m src.gold
```

Os módulos são executados a partir da raiz do projeto, com `python -m`.

## Camada Raw: ANP

- **Fonte:** dados abertos da ANP, levantamento de preços de combustíveis (arquivo `ca-2026-01.zip`, coletas de 02/01 a 29/06/2026).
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

## Camadas Raw e Silver: Banco Central

- **Fonte:** API SGS do Banco Central, série 1 (dólar, venda, diário), de 01/01/2026 a 30/06/2026.
- **Raw:** JSON lido com schema explícito (tudo como `string`) e gravado em `saida/raw/bc` (122 linhas).
- **Silver:** `data` convertida para date, `valor` para decimal(10,4) e coluna `mes` (`yyyy-MM`). Sem nulos. Gravada em `saida/silver/bc`.

## Camada Gold

Une a Silver da ANP com a Silver do Banco Central e grava a tabela analítica em `saida/gold`. Granularidade: uma linha por UF, produto e mês (908 linhas, de janeiro a junho de 2026).

| Coluna | Tipo | Significado |
|---|---|---|
| `estado_sigla`, `produto`, `mes` | string | chaves da tabela (`mes` no formato `yyyy-MM`) |
| `preco_medio` | decimal(11,2) | média do valor de venda, em R$ por litro |
| `qtd_coletas` | long | número de coletas que sustentam a média |
| `dolar_medio` | decimal(11,4) | média mensal do dólar (venda) |
| `preco_medio_usd` | decimal | `preco_medio` dividido por `dolar_medio`, em US$ por litro |

Regras:

- A ANP é agregada por `estado_sigla`, `produto` e `mes`, com o mês derivado de `data_da_coleta`.
- O dólar é a média mensal da Silver do Banco Central.
- O join é `left` pela coluna `mes`: todas as linhas de combustível são mantidas e nenhuma ficou sem dólar (0 nulos). A contagem permanece em 908.
- O valor de compra não é estimado, porque a ANP não divulga esse dado. No lugar, a Gold entrega o preço em dólar.

## Decisão: valor de compra

A ANP não divulga o valor de compra nesta base, e por isso a coluna vem 100% nula. Ela é mantida na Silver para refletir a fonte. O valor de compra não é estimado em nenhuma camada. Em seu lugar, a Gold entrega o preço médio em dólar (`preco_medio_usd`).

## Próximos passos

- Testes com dados sintéticos (pytest)
- CI com GitHub Actions
- Devcontainer com Java 21
- Parametrizar o período do download (hoje fixo no primeiro semestre de 2026)
