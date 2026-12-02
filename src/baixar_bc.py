import json
import pathlib

import requests

URL_BASE = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.1/dados"
DATA_INICIAL = "01/01/2026"
DATA_FINAL = "30/06/2026"
PASTA_JSON = "data/bc"

def baixar(pasta: str) -> None:
    pathlib.Path(pasta).mkdir(parents=True, exist_ok=True)
    params = {
    "formato": "json",
    "dataInicial": DATA_INICIAL,
    "dataFinal": DATA_FINAL,
}
    resp = requests.get(URL_BASE, params=params, timeout=60)
    resp.raise_for_status()

    dados = resp.json()
    print(len(dados), dados[0])

    arquivo = pathlib.Path(pasta) / "dolar_sgs1.json"
    with open(arquivo, "w", encoding="utf-8") as f:
        json.dump(dados, f, ensure_ascii=False)

    print(f"salvo em {arquivo}")

if __name__ == "__main__":
    baixar(PASTA_JSON)