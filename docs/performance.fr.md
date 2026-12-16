# Performance et volume

## Coût du mode par défaut

Par défaut, `download_updates` et `SDMXDownloader` ont une logique strictement incrémentale dans laquelle chaque requête est téléchargée et sauvegardée en base de données l'une après l'autre. **Chaque** requête non vide a ainsi sa propre transaction DuckLake (upsert, audit, etc.) et **tout le registre** est réécrit après chaque requête. Ce mode est sûr, mais coûteux sur un rattrapage complet (qui peut concerner 10 000 à 100 000 requêtes par exemple). Le registre pèse plusieurs dizaines de Mo, et le réécrire à répétition a un coût quadratique. De plus, chaque requête crée des snapshots et des fichiers Parquet.

Le banc de test (`tests/integration/core/test_download_buffering.py`) a mesuré ces coûts avec 2 000 requêtes dont 100 non vides, 2 *dataflows* et un registre sur S3 simulé.

| Mode                                                   | Écritures du registre | Lots DuckLake | Snapshots |
|--------------------------------------------------------|----------------------:|--------------:|----------:|
| par défaut                                             | 2 000                 | 100           | 200       |
| `registry_flush_every=500`, `write_batch_queries=500`  | 4                     | 2             | 4         |

Un upsert de `dt-ducklake-manager` crée deux snapshots. Le premier correspond à l'écriture de la table de faits et le second à l'horodatage `dataset_metadata.updated_at`.

## Paramètres

La fonction de téléchargement peut ainsi être paramétrée de manière à contrôler plus finement les écritures en base de données.

| Paramètre                | Défaut | Effet |
|--------------------------|--------|-------|
| `registry_flush_every`   | `1`    | Persiste le registre après ce nombre d'entrées validées. |
| `registry_flush_seconds` | `None` | Persiste aussi le registre après ce délai (vérifié à chaque validation). |
| `registry_shard_key`     | `None` | Fonction `query → str` qui fragmente le registre. Seuls les fragments modifiés sont réécrits. |
| `write_batch_rows`       | `None` | Écrit le lot d'un schéma dès qu'il atteint ce nombre de lignes. |
| `write_batch_queries`    | `None` | Écrit le lot d'un schéma dès qu'il atteint ce nombre de requêtes non vides. |
| `update_options`         | `None` | Transmet des options à `DatabaseUpdater.update_database` (par exemple `allow_new_columns`). |
| `build_options`          | `None` | Transmet des options à `DuckLakeTablesBuilder.build_schema` (par exemple `partition_by`). |
| `ducklake_options`       | `None` | Applique des options DuckLake pendant la durée de la connexion (dont `data_inlining_row_limit`). |
| `run_id`                 | `None` | Enregistre un identifiant d'exécution sur chaque snapshot écrit. |

## Invariant du registre

Une entrée du registre n'avance **jamais** avant l'écriture réussie des données de sa requête. Lors d'un téléchargement par lot, dans lequel plusieurs téléchargements sont effectués successivement avant l'écriture de leurs résultats en base de données, les lots se construisent **par schéma** (un par *dataflow*), puis sont concaténés et dédupliqués par clé primaire (la dernière valeur l'emporte). Les entrées de leurs requêtes ne sont validées qu'après l'écriture du lot.

Si l'écriture d'un lot échoue, aucune de ses entrées n'avance. L'erreur est comptée pour chacune de ses requêtes dans le `DownloadReport`, ces requêtes seront retéléchargées à l'exécution suivante, et l'exécution continue. Une requête vide valide son entrée immédiatement.

## Arrêts

Les lots en attente et le registre sont persistés à la fin de l'exécution, à l'expiration de `max_runtime`, sur exception et sur `SIGTERM` (arrêt d'un pod Kubernetes). Pendant `run()`, un gestionnaire de signal est installé puis restauré. Cette installation n'a lieu que dans le thread principal, et un avertissement est journalisé ailleurs.

Un `SIGTERM` interrompt la récupération en cours, mais jamais une écriture DuckLake ni une persistance du registre. `run()` renvoie alors son rapport avec `stopped_early=True`. Le délai de grâce du pod (`terminationGracePeriodSeconds`) doit couvrir l'écriture d'un lot.

## Diagnostics

`DownloadReport` expose `n_registry_flushes`, `n_write_batches` et `rows_pending_at_stop` (qui doit toujours valoir `0`). Ces valeurs figurent aussi dans `to_metrics()`. Avec la mise en tampon, le `QueryReport` d'une requête non vide est publié (et `on_query_complete` appelé) quand son lot est écrit ou a échoué.

## Mémoire

Les DataFrames téléchargés au sein d'un lot restent en mémoire jusqu'à son écriture. L'empreinte est donc bornée par `write_batch_rows` multiplié par le nombre de *dataflows* actifs.

## Rejeu sans nouvelles données

Lors d'un rejeu où rien n'a changé, chaque requête demande seulement au fournisseur si ses données ont été mises à jour. Cette réponse est mise en cache par exécution (un appel par dataflow et par version pour Eurostat, un par période pour Comtrade). Eurostat la lit dans l'artefact du dataflow (quelques kilo-octets) plutôt que dans la contrainte de données.

Sur 2 000 requêtes hors ligne (registre fragmenté en 27 fragments, persisté toutes les 500 requêtes), l'orchestrateur lui-même coûte alors environ 0,7 ms par requête. Tout ce qui subsiste dans un long rejeu est ainsi lié à des logiques en dehors de `statflows`. `DownloadReport.callback_seconds` mesure à cette fin le temps passé dans le callback `on_query_complete` (par exemple un appel synchrone à un outil de suivi d'expériences pour chaque requête).

## Registre fragmenté

Avec `registry_shard_key`, le registre `registries/x_last_download.json` devient un répertoire `registries/x_last_download/<fragment>.json`. Un registre existant en fichier unique est migré à la première persistance (les entrées des requêtes absentes de l'exécution vont dans `_default.json`). Le fichier historique reste en place. À la lecture, les deux formats sont fusionnés et la date la plus récente l'emporte.

Une écriture ne coûte que les fragments touchés depuis la persistance précédente. Il faut donc choisir une clé **corrélée à l'ordre de traitement**, par exemple une dimension sur laquelle itère la boucle de téléchargement, sinon, chaque persistance toucherait tous les fragments.

Les étapes en aval lisent le registre sans dépendre de son format.

```python
from statflows import iter_registry_entries

for entry in iter_registry_entries(
    "registries/eurostat_last_download.json", bucket="my-bucket"
):
    print(
        entry.identity_key, entry.dataflow, entry.last_download
    )  # RegistryEntry figé
```

## Conditionner les étapes en aval

`last_download` avance à chaque téléchargement réussi, même quand rien n'a changé, et il pilote donc la priorisation dans le téléchargement des requêtes. Pour décider si les étapes en aval doivent s'exécuter, on utilise `entry.last_modified` (et `entry.last_modified_snapshot`). Ces champs n'avancent que lorsque le téléchargement a réellement inséré ou modifié des lignes dans DuckLake. Pour savoir quoi recalculer, on lit le flux de changements de DuckLake à partir d'un repère conservé par l'étape en aval.

```python
from dt_ducklake_manager.tables import changes_since

changes = changes_since(
    conn, "db", "namq_10_gdp", since_snapshot=watermark, time_column="TIME_PERIOD"
)
if changes.modified:
    recompute(start_period=changes.min_time_period)
    watermark = changes.current_snapshot  # Persisté une fois l'étape réussie
```

## Compaction et inlining

`write_dataframe` ne force pas `compact_after_update`. La compaction après écriture suit la valeur par défaut de `update_database` dans `dt-ducklake-manager`. Compacter après chaque lot peut coûter cher, et il vaut mieux placer la compaction en fin d'exécution ou dans une maintenance planifiée. `update_options={"compact_after_update": False}` la désactive.

Quand elle est active, la compaction s'exécute après la validation de chaque upsert, donc une fois par lot. Elle correspond à la compaction légère de `dt-ducklake-manager` sur `<schema>.fact_table`, c'est-à-dire `ducklake_merge_adjacent_files` puis `ducklake_rewrite_data_files`. Elle n'expire aucun snapshot, ne supprime aucun fichier et ne vide pas les données inlinées. Ses échecs sont journalisés sans interrompre l'écriture.

`DuckLakeConnector` accepte l'option ATTACH `DATA_INLINING_ROW_LIMIT` (argument `data_inlining_row_limit`). `ducklake_options={"data_inlining_row_limit": N}` la fixe pendant la durée de la connexion de l'exécution, sans modifier durablement le connecteur (les autres clés sont fusionnées dans ses options `set_option`). Les écritures de moins de `N` lignes restent alors dans le catalogue plutôt que dans des fichiers Parquet. Elles y restent jusqu'à un vidage explicite (`ducklake_flush_inlined_data`), que la compaction après écriture n'effectue pas.

## Configuration recommandée pour 100 000 requêtes et plus

```python
from datetime import timedelta

report = download_updates(
    client=EurostatClient(),
    queries=queries,  # ~100 000 requêtes, déclarant dans la boucle externe
    connector=connector,
    structures_path="registries/comext_structures.json",
    last_download_path="registries/comext_last_download.json",
    bucket="my-bucket",
    max_runtime=timedelta(hours=23),
    # Registre avec au plus une écriture par 1 000 entrées ou par 5 minutes,
    # fragmenté par dataflow et par déclarant
    registry_flush_every=1_000,
    registry_flush_seconds=300,
    registry_shard_key=lambda q: f"{q.dataflow}_{q.dimensions.get('reporter')}",
    # DuckLake avec une transaction par lot de 500 requêtes ou de 500 000 lignes
    write_batch_queries=500,
    write_batch_rows=500_000,
    run_id="comext-2026-10-01",
)
assert report.rows_pending_at_stop == 0
```

Sur 100 000 requêtes, le registre passe de 100 000 réécritures complètes à une centaine de persistances limitées aux fragments touchés. Le catalogue passe alors d'une transaction par requête non vide à une par tranche de 500 (plus un lot partiel par *dataflow* en fin d'exécution).

## Listes de codes avec libellés

`statflows.core.factory.codelist_frame(client, dimension, structure=None)` renvoie un DataFrame avec `code`, `label` (et `parent` pour les nomenclatures hiérarchiques) pour `EurostatClient` et `ComtradeClient`. Les listes de codes sont mises en cache par client. Celles déjà téléchargées pour construire les requêtes ne coûtent donc pas un second appel réseau.

```python
from statflows.core.factory import codelist_frame

structure = client.get_dataflow_structure("DS-045409")
products = codelist_frame(client, "product", structure)  # Eurostat Comext
countries = codelist_frame(
    comtrade_client, "reporter", keep_metadata=True
)  # ISO, isGroup...
```
