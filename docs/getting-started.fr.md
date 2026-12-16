# Démarrage

## Installation

Le package s'installe depuis git, car il n'est pas encore publié sur PyPI.

```bash
# Noyau seul : clients, analyse des réponses et requêtes ponctuelles
pip install "git+https://github.com/qbolliet/statflows"

# Avec le stockage S3 pour les registres JSON
pip install "statflows[s3] @ git+https://github.com/qbolliet/statflows"

# Avec l'écriture DuckLake (installe dt-ducklake-manager et duckdb)
pip install "statflows[ducklake] @ git+https://github.com/qbolliet/statflows"

# Tout
pip install "statflows[all] @ git+https://github.com/qbolliet/statflows"
```

| Extra        | Contenu                     | Nécessaire pour                                                         |
|--------------|-----------------------------|-------------------------------------------------------------------------|
| *(base)*     | `requests`, `pandas`, `pyarrow`, `pyyaml` | clients, requêtes ponctuelles, analyse des réponses, registres JSON **en local** |
| `s3`         | `boto3`, `s3fs`             | lecture et écriture des registres JSON **dans un bucket** (`Loader` / `Saver` avec `bucket=...`, `download_updates` avec `bucket=...`) |
| `ducklake`   | `duckdb`, `dt-ducklake-manager` | `statflows.core.download`                                           |
| `all`        | tous les extras             | tout                                                                    |

Le noyau (`import statflows`, `statflows.core`, `statflows.sources`, `statflows.storage`) s'importe sans aucun extra. `statflows.storage.json` (`Loader` et `Saver`) s'importe aussi et fonctionne **en local** sans l'extra `s3`. Un appel avec `bucket=...` sans `boto3` installé lève une `ImportError` explicite. `statflows.core.download` ne se charge que par un import explicite et nécessite l'extra `ducklake`.

## Exemples

### 1. Une requête Eurostat ponctuelle (sans DuckLake)

```python
from statflows import EurostatClient

client = EurostatClient()  # SDMX 3.0 par défaut

df = client.get_data(
    "namq_10_gdp",
    dimensions={"geo": ["FR", "DE"], "na_item": "B1GQ", "unit": "CP_MEUR"},
    start_period="2020-Q1",
    last_n_observations=8,
)
print(df.head())
```

### 2. Un aller-retour `Loader` / `Saver` JSON sur S3

```python
from statflows.storage.json import Loader, Saver

# Identifiants lus dans les variables d'environnement AWS_* (ou transmis en
# arguments nommés aws_access_key_id=..., aws_secret_access_key=..., endpoint_url=...)
registry = {
    "DOWNLOADS": {
        "eurostat:namq_10_gdp": {"last_download": "2026-08-31T00:00:00Z"},
    }
}

Saver().save(
    "registries/last_download.json",
    registry,
    bucket="my-bucket",
    indent=2,
)

# Avec missing_ok=True, un objet absent (premier lancement) donne None au lieu d'une exception
loaded = (
    Loader().load(
        "registries/last_download.json",
        bucket="my-bucket",
        missing_ok=True,
    )
    or {}
)

assert loaded == registry
```

### 3. Un `download_updates` complet vers un catalogue DuckLake local

```python
from datetime import timedelta

from dt_ducklake_manager import DuckLakeConnector

from statflows import EurostatClient
from statflows.core.factory import build_queries
from statflows.core.download import download_updates

# Catalogue DuckLake local, avec ses métadonnées dans catalog.ducklake et ses
# données Parquet sous data/ (aucun serveur PostgreSQL nécessaire)
connector = DuckLakeConnector("catalog.ducklake", "data/")

queries = build_queries(
    "eurostat",
    [
        {
            "dataflow": "namq_10_gdp",
            "dimensions": {"geo": ["FR", "DE"], "na_item": "B1GQ"},
        },
        {
            "dataflow": "une_rt_q",
            "dimensions": {"geo": ["FR", "DE"], "sex": "T", "age": "TOTAL"},
        },
    ],
)

report = download_updates(
    client=EurostatClient(),
    queries=queries,
    connector=connector,
    structures_path="registries/eurostat_structures.json",
    last_download_path="registries/eurostat_last_download.json",
    n_observations=10,
    max_runtime=timedelta(hours=1),
)

print(report)  # DownloadReport (requêtes traitées, lignes écrites, erreurs, HTTP)
```

Le second appel avec les mêmes requêtes ne télécharge que les observations nouvellement publiées (mode incrémental), à partir des dates enregistrées dans `eurostat_last_download.json`.
