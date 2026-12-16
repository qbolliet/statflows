# Stockage

## Registres JSON

`statflows.storage.json` fournit [`Loader`][statflows.storage.json.loader.Loader] et [`Saver`][statflows.storage.json.saver.Saver], qui lisent et écrivent des documents JSON sur le système de fichiers local ou, quand `bucket=...` est fourni, sur S3.

- Le chemin cible doit se terminer par `.json`.
- Les écritures locales sont **atomiques** (fichier temporaire puis renommage).
- `Loader.load(..., missing_ok=True)` renvoie `None` pour un objet absent au lieu de lever une exception. Cette option est pratique au premier lancement, mais une erreur reste levée pour un fichier mal formé.
- `Saver.save(..., indent=..., ensure_ascii=...)` transmet ses options à `json.dump`.

L'accès à S3 nécessite l'extra `s3`. Les identifiants sont lus dans les variables d'environnement `AWS_*` standard (`AWS_S3_ENDPOINT`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`) ou transmis en arguments nommés. La classe [`S3Connection`][statflows.storage._connection.S3Connection] détaille ces options.

## Fonctions DuckLake

Les fonctions de table DuckLake appartiennent à `dt-ducklake-manager`, qui maîtrise la disposition du schéma qu'elles écrivent (table de faits, `metadata`, `dataset_metadata`). Elles comprennent `write_dataframe` et `write_dataframe_with_report` (création du schéma au premier appel, puis upsert par clé primaire), `fact_table_exists`, `current_snapshot` et `changes_since` (lignes modifiées depuis un snapshot).

On les importe depuis `dt_ducklake_manager.tables` (extra `ducklake`). Le [guide des fonctions de table](https://qbolliet.github.io/dt-ducklake-manager/fr/tables/) les décrit. L'orchestrateur de téléchargement écrit à travers elles, et la section [Conditionner les étapes en aval](downloads.md#conditionner-les-etapes-en-aval) montre comment une étape en aval lit le flux de changements.
