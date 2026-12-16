# statflows

`statflows` fournit des clients pour des API statistiques (Eurostat, OECD, COMTRADE, UNSD) et un orchestrateur de téléchargements incrémentaux. L'orchestrateur industrialise le téléchargement des bases de données et le suivi de leurs mises à jour. Les fournisseurs qui utilisent SDMX partagent une structure logicielle commune. Cette structure est adaptée aux autres fournisseurs.

## Ce que fait le package

Le package se compose de quatre sous-packages.

- **`statflows.sources`** regroupe les clients `EurostatClient`, `OECDClient`, `ComtradeClient` et `UNSDClient`. Chaque client construit ses URL à partir de la structure du *dataflow*, applique la limitation de débit propre au fournisseur, analyse la réponse (CSV, SDMX-JSON ou SDMX-ML) et renvoie un `pandas.DataFrame`. Les clients SDMX acceptent les versions 2.1 et 3.0 de l'API.
- **`statflows.core`** forme le socle commun. Il contient le client HTTP (`APIClient`), les limiteurs de débit, un registre des structures de *dataflow* et des rapports d'exécution structurés (`DownloadReport`, `QueryReport`). Il fournit aussi les fonctions `build_client`, `build_queries`, `filter_codes` et `codelist_frame` (listes de codes avec leurs libellés, pour Eurostat et Comtrade). `ClientFactory` est une recette sérialisable qui construit un client à partir d'un alias de fournisseur ou d'un chemin pointé. Elle valide les options et masque les identifiants.
- **`statflows.core.download`** contient l'orchestrateur `download_updates` / `SDMXDownloader`. Pour une liste de requêtes, il effectue un premier téléchargement **complet** des séries manquantes, puis un téléchargement **incrémental** des séries déjà présentes. Il écrit dans un catalogue DuckLake (un schéma par *dataflow*) et tient à jour un registre JSON des dates de dernier téléchargement. Ce registre est un fichier unique ou fragmenté, et `iter_registry_entries` le lit. L'orchestrateur peut aussi regrouper les écritures du registre et du catalogue (voir « Performance et volume »).
- **`statflows.storage`** contient `S3Connection` (session `boto3` / `s3fs` partagée) et `statflows.storage.json` (`Loader` et `Saver` pour les registres JSON, en local ou sur S3). Les fonctions de table DuckLake (`write_dataframe`, `changes_since`...) se trouvent dans `dt_ducklake_manager.tables`.

## Pour aller plus loin

- La page [Démarrage](getting-started.md) présente l'installation et des exemples exécutables.
- La page [Fournisseurs de données](providers.md) décrit les quatre clients et ce qu'ils ont en commun.
- La page [Téléchargements incrémentaux](downloads.md) explique le fonctionnement de `download_updates`.
- La page [Performance et volume](performance.md) décrit la mise en tampon et la fragmentation pour des dizaines de milliers de requêtes.
- La page [Stockage](storage.md) traite des registres JSON, de S3 et des fonctions DuckLake.
- La section [Documentation de l'API](api/core/APIClient.md) donne la référence de l'implémentation, en anglais.
