# Téléchargements incrémentaux

[`download_updates`][statflows.core.download.download_updates] enveloppe [`SDMXDownloader`][statflows.core.download.SDMXDownloader] dans un appel unique. Pour une liste de requêtes, la fonction réalise les étapes suivantes.

1. Elle **priorise** les requêtes en traitant d'abord les séries absentes du registre.
2. Elle lance un **téléchargement complet** pour les séries pas encore stockées et un **téléchargement incrémental** pour les autres. Ce dernier ne récupère que ce qui a été publié depuis la date enregistrée. Les deux passent par `client.fetch_updates`.
3. Elle **écrit** chaque résultat dans un catalogue DuckLake, avec un schéma par *dataflow* (création à la première écriture, puis upsert par clé primaire).
4. Elle enregistre la date du dernier téléchargement de chaque requête dans un **registre JSON**, stocké en local ou sur S3. Elle y conserve aussi la date et le snapshot DuckLake du dernier téléchargement qui a effectivement **modifié** les données.

![Parcours des requêtes dans download_updates](assets/images/download_pipeline_fr.png)

!!! note "Invariant du registre"
    Une entrée du registre n'avance **jamais** avant l'écriture des données de sa requête. Une écriture qui échoue laisse l'entrée intacte, et la requête est simplement retéléchargée à l'exécution suivante.

## Le rapport d'exécution

`download_updates` renvoie un [`DownloadReport`][statflows.core.reports.DownloadReport] qui contient des informations concernant les requêtes traitées, les lignes écrites, les erreurs, les statistiques HTTP et de limitation de débit, les `stopped_early`. Ce rapport se compose d'un [`QueryReport`][statflows.core.reports.QueryReport] par requête. `report.to_metrics()` l'aplatit pour un outil de suivi d'expériences, et le callback `on_query_complete` diffuse chaque `QueryReport` dès qu'il est prêt.

## Vérification de la dernière mise à jour et cache par exécution

OECD filtre les téléchargements incrémentaux côté serveur (`updated_after`). Eurostat et UN Comtrade ne le peuvent pas. Avant de télécharger une requête, leur client demande donc *quand les données ont été mises à jour pour la dernière fois*, et il saute la requête si rien n'a changé depuis la date enregistrée.

Beaucoup de requêtes partagent cette question. C'est le cas de tous les lots de produits d'un dataflow Eurostat, ou de tous les lots de produits d'une période Comtrade. [`FreshnessCheckMixin`][statflows.core.client.FreshnessCheckMixin] met donc la réponse en cache pour l'exécution. Il fournit toute la logique de `fetch_updates`.

![Vérification de la dernière mise à jour dans fetch_updates](assets/images/freshness_cache_fr.png)

| Fournisseur | Clé de fraîcheur | Source de la dernière mise à jour | Récupération incrémentale |
|-------------|------------------|-----------------------------------|---------------------------|
| Eurostat | `(dataflow, version)` | annotation `UPDATE_DATA` de l'artefact du dataflow | les `n_observations` dernières observations |
| UN Comtrade | période, fréquence, type, classification, déclarants | `lastReleased` de la disponibilité tariffline | nouvelle récupération complète de la tranche |

Un dataflow Eurostat interrogé par 1000 requêtes coûte donc **une** requête de quelques kilo-octets par exécution, au lieu de 1000 requêtes.

### Règles du cache

- Le cache vit dans l'instance du client, n'est jamais persisté et se vide au début de chaque `SDMXDownloader.run()`.
- Une date de dernière mise à jour strictement postérieure à `since` déclenche toujours le téléchargement. Une date inconnue (recherche échouée ou aucune date publiée) déclenche un rafraîchissement par précaution.
- Une recherche échouée est mémorisée pendant `FRESHNESS_FAILURE_TTL` secondes (5 minutes par défaut) avant une nouvelle tentative. Un fournisseur indisponible ne coûte donc pas une recherche vouée à l'échec par requête, et une courte panne n'oblige pas à rafraîchir toute l'exécution. Comtrade mémorise l'échec pour toute l'exécution à cause de son quota quotidien.
- Une requête sautée sur une réponse en cache voit la date de son entrée de registre fixée à l'instant où cette réponse a été demandée, et non au début de la requête. Une mise à jour publiée pendant l'exécution est donc détectée à l'exécution suivante.
- L'orchestrateur appelle le client depuis un seul thread. Un client ne doit donc pas être partagé entre plusieurs threads.

### Observabilité

Chaque `QueryReport.freshness` compte les recherches envoyées (`n_checks`), les réponses servies par le cache (`n_cache_hits`) et les recherches non résolues (`n_unresolved`). `DownloadReport.to_metrics()` les additionne sous les noms `n_freshness_checks`, `n_freshness_cache_hits` et `n_freshness_unresolved`, à côté de `n_http_requests`.

## Limite de durée et arrêt propre

`max_runtime` (23 heures par défaut) arrête la boucle entre deux requêtes une fois l'échéance écoulée. Dans le cas d'un `SIGTERM` (par exemple l'arrêt d'un pod Kubernetes), la récupération en cours est interrompue, les écritures en attente et le registre sont vidés, et `run()` renvoie son rapport avec `stopped_early=True`.

### Quota épuisé

Un quota journalier peut imposer une attente de près de 24 heures au milieu d'une requête. L'exécution s'arrête alors, dans deux cas :

- le limiteur de débit devrait attendre plus d'une minute **et** au-delà de l'échéance `max_runtime`. Une telle attente n'est jamais entamée. Les attentes plus courtes (limites par seconde ou par minute) sont inchangées, comme toute attente avec `max_runtime=None` ;
- le fournisseur refuse un appel pour quota épuisé, avec ou sans échéance. Cette détection ne concerne pour l'instant que Comtrade (HTTP 429 avec le message « Rate limit exceeded », après épuisement des courtes retentatives). Tout autre refus, clé invalide comprise, reste une erreur de la requête.

La requête en cours n'est ni enregistrée ni comptée en échec : elle est reprise à l'exécution suivante. Les écritures en attente et le registre sont vidés, et le rapport porte `stopped_early=True` avec le motif dans `stop_reason`.

En dehors de l'orchestrateur, un client Comtrade lève [`RateLimitExceeded`][statflows.core.rate_limiter.RateLimitExceeded] sur un tel refus. Elle ne dérive pas de `Exception` : `except Exception` ne l'attrape donc pas.

## Lecture du registre

Les étapes en aval lisent le registre avec [`iter_registry_entries`][statflows.core.registry.iter_registry_entries]. Cette fonction marche que le registre soit un fichier unique ou fragmenté, local ou sur S3, et elle produit des objets [`RegistryEntry`][statflows.core.registry.RegistryEntry] figés.

Chaque entrée porte deux dates, qui ont des usages différents.

| Champ | Avance quand | Sert à |
| --- | --- | --- |
| `last_download` | chaque téléchargement réussi, même sans changement | prioriser le prochain téléchargement |
| `last_modified` (et `last_modified_snapshot`) | le téléchargement a réellement inséré ou modifié des lignes dans DuckLake | décider si les étapes en aval doivent s'exécuter |

Une réponse vide, ou un upsert de valeurs identiques à celles déjà stockées, ne fait avancer que `last_download`. `last_modified` vaut `None` pour une requête dont les données n'ont jamais été écrites. `DownloadReport.n_modified` (et `QueryReport.data_modified`) donnent la même information pour l'exécution qui vient de se terminer.

## Conditionner les étapes en aval

Le registre indique *si* une requête a changé. Pour savoir *quoi* recalculer, il faut lire le flux de changements de DuckLake avec [`changes_since`](https://qbolliet.github.io/dt-ducklake-manager/api/tables/changes_since/) de `dt-ducklake-manager`. La lecture part d'un **repère propre à l'étape en aval**, c'est-à-dire du dernier snapshot que cette étape a traité.

```python
from dt_ducklake_manager.tables import changes_since

watermark = load_my_watermark()  # None au premier lancement
changes = changes_since(conn, "db", "namq_10_gdp", watermark, time_column="TIME_PERIOD")
if changes.modified:
    recompute(start_period=changes.min_time_period)  # période la plus ancienne touchée
    save_my_watermark(changes.current_snapshot)  # seulement une fois l'étape réussie
```

Comme le repère appartient au consommateur, une exécution en aval sautée ou échouée ne fait perdre aucune information dans la base de données générée par le téléchargement dans statflows, car l'appel suivant couvre tous les snapshots écoulés. Un snapshot qui n'a fait qu'horodater des métadonnées (un upsert inchangé) ne compte pas comme un changement. La colonne de temps est un argument explicite. En passant la dimension temporelle SDMX, `TIME_PERIOD`, on obtient `min_time_period` (sans `time_column`, il vaut `None`).

### Tranches touchées et lectures épinglées

`min_time_period` est une valeur unique pour toute la table. Quand une étape travaille par tranches (un millésime, un contexte millésime x période, un déclarant...), on demande les valeurs distinctes des colonnes qui les définissent avec `key_columns`. On épingle aussi la borne supérieure des changements au snapshot auquel l'étape lit.

```python
from dt_ducklake_manager.tables import changes_since, current_snapshot

pinned = current_snapshot(
    conn, "db"
)  # Lecture de chaque table d'entrée À ce snapshot (VERSION => pinned)
changes = changes_since(
    conn,
    "db",
    "indicators",
    watermark,
    key_columns=["classification", "TIME_PERIOD"],
    until_snapshot=pinned,
)
for (
    classification,
    period,
) in changes.changed_keys:  # Lignes insérées, modifiées ou supprimées
    recompute(classification, period)
save_my_watermark(changes.current_snapshot)  # Égal à pinned
```

`changed_keys` couvre les lignes insérées, les deux images des lignes modifiées et les lignes supprimées. Il vaut `None` quand aucune colonne de clé n'est demandée, et un ensemble vide quand rien n'a changé. Au premier lancement (`watermark=None`), il contient tous les tuples distincts de la table. Il faut donc choisir des colonnes grossières, et non la clé primaire d'une grande table. Avec `until_snapshot`, une écriture validée par un autre processus pendant l'étape est laissée à l'exécution suivante au lieu d'être lue à moitié.

!!! warning "Expiration des snapshots"
    `changes_since` lève `ValueError` quand les snapshots qui suivent le repère ont expiré (`ducklake_expire_snapshots`). Les changements ne peuvent alors plus être connus. Il faut tout recalculer et repartir de `changes_since(..., None)`. La durée de conservation des snapshots doit dépasser l'intervalle entre deux exécutions en aval.

Pour les gros rattrapages, la page [Performance et volume](performance.md) donne des réglages utiles.
