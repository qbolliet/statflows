# Fournisseurs de données

Le sous-package `statflows.sources` fournit un client par fournisseur. Tous héritent de [`APIClient`][statflows.core.client.APIClient] (session HTTP avec relances, `close()`, gestionnaire de contexte) et chargent leur limite de débit depuis `statflows/parameters/<provider>.json`.

| Client | Fournisseur | Protocole | Principaux points d'entrée |
|--------|-------------|-----------|----------------------------|
| [`EurostatClient`][statflows.sources.eurostat.client.EurostatClient] | Eurostat | SDMX 3.0 (par défaut) / 2.1 | `get_data`, `get_structure`, `get_codelist`, `list_all_dataflows` |
| [`OECDClient`][statflows.sources.oecd.client.OECDClient] | OECD | SDMX 2.1 / 3.0 | `get_data`, `get_structure`, `list_all_dataflows` |
| [`ComtradeClient`][statflows.sources.comtrade.client.ComtradeClient] | UN Comtrade | REST (hors SDMX) | `get_data`, `get_metadata`, `get_codelist`, `get_valid_periods` |
| [`UNSDClient`][statflows.sources.unsd.client.UNSDClient] | UN Statistics Division | classeurs statiques | `list_available_tables`, `get_correspondence` |

## Fournisseurs SDMX (Eurostat, OECD)

Les deux clients dérivent de [`AbstractSDMXClient`][statflows.core.client.AbstractSDMXClient]. Une requête suit toujours le même parcours.

1. Le **constructeur d'endpoint** ([`SDMXEndpointBuilder`][statflows.core.sdmx.SDMXEndpointBuilder]) construit l'URL, les en-têtes et les paramètres pour la version d'API choisie.
2. Le **limiteur de débit** bloque l'appel jusqu'à ce que le quota du fournisseur l'autorise.
3. La réponse (CSV, SDMX-JSON ou SDMX-ML) est **transformée** en `pandas.DataFrame`.
4. La structure du *dataflow* ([`DataflowStructure`][statflows.core.structures.DataflowStructure]) est mise en cache dans un [`DataflowStructureRegistry`][statflows.core.structures.DataflowStructureRegistry]. Ce cache permet de désigner les dimensions par leur **nom ou leur position**.

```python
from statflows import OECDClient

client = OECDClient()
df = client.get_data(
    agency="OECD.SDD.STES",
    dataflow="DSD_KEI@DF_KEI",
    dimensions={"REF_AREA": ["FRA", "DEU"]},
    start_period="2020",
)
```

## UN Comtrade

Comtrade ne suit pas SDMX. `ComtradeClient.get_data` envoie une requête tariffline par période. Quand une réponse atteint la limite d'enregistrements par appel, le client la subdivise récursivement selon les dimensions qui définissent le flux, jusqu'à ce que chaque morceau tienne dans la limite. Il renvoie un tuple `(DataFrame, request_metadata)`.

## Téléchargements incrémentaux d'un nouveau fournisseur

Un fournisseur dont l'API offre un filtre « mis à jour après » côté serveur implémente directement `fetch_updates`, comme c'est le cas pour le client OCDE. Dans les autres cas, on place d'abord [`FreshnessCheckMixin`][statflows.core.client.FreshnessCheckMixin] parmi les classes parentes et on implémente deux méthodes `_freshness_key` qui détermine la clé commune à toutes les requêtes d'un dataflow et `_fetch_last_update` qui permet à partir de cette clé de déterminer la dernière date de mise à jour du dataflow. Le mixin apporte le gabarit, le cache par exécution et ses compteurs.

```python
from statflows.core.client import AbstractSDMXClient, FreshnessCheckMixin


class MyClient(FreshnessCheckMixin, AbstractSDMXClient):
    def _freshness_key(self, query):
        # Clé identique pour toutes les requêtes d'un dataflow, quels que soient leurs filtres
        return (query.dataflow, query.version)

    def _fetch_last_update(self, query):
        # Un seul appel au fournisseur par clé et par exécution (une exception est possible)
        return self.get_last_update_from_the_api(query.dataflow)
```

On peut aussi surcharger `_fetch_incremental(query, n_observations)` (par défaut, un `execute_query` complet) et `_log_no_update`. La page [Téléchargements incrémentaux](downloads.md#verification-de-la-derniere-mise-a-jour-et-cache-par-execution) détaille les règles du cache.

## Correspondances UNSD

`UNSDClient.get_correspondence(source, target, kind="conversion")` télécharge une table de correspondance entre deux nomenclatures (par exemple `"HS2022"` vers `"HS2017"`). Le client la normalise selon le schéma canonique `source_classification`, `source_code`, `target_classification`, `target_code`, `relationship`.

## Limitation de débit

Chaque client applique les limites déclarées dans `parameters/<provider>.json` au moyen d'un [`RateLimiter`][statflows.core.rate_limiter.RateLimiter] (fenêtre glissante), ou d'un [`CompositeRateLimiter`][statflows.core.rate_limiter.CompositeRateLimiter] quand plusieurs limites s'appliquent en même temps. Les temps d'attente et les nombres de requêtes apparaissent dans les [`HttpStats`][statflows.core.reports.HttpStats] et les [`RateLimitStats`][statflows.core.reports.RateLimitStats] de chaque rapport.

### Abonnements Comtrade

L'argument `subscription` de `ComtradeClient` doit correspondre à l'offre de la clé d'abonnement. Il fixe le quota journalier et le plafond d'enregistrements par appel.

| `subscription` | Appels par jour | Enregistrements par appel | Appels par seconde |
| --- | --- | --- | --- |
| `free` (défaut) | 500 | 100 000 | 1 |
| `premium_individual` | 5 000 | 250 000 | 1 |
| `premium_institutional` | illimités | 250 000 | 1 |

```python
ComtradeClient(subscription="premium_individual")
ClientFactory("comtrade", options={"subscription": "premium_individual"})
```

Deux arguments facultatifs remplacent les valeurs de l'offre : `rate_limit` (même format que `RATE_LIMIT`, un dictionnaire `{requests, unit, count}` ou une liste) et `records_limit`.

Une réponse atteignant le plafond (ou `max_records`, s'il est inférieur) est considérée comme tronquée, et la requête est subdivisée. Il en va de même d'une réponse d'exactement 100 000 enregistrements, quelle que soit l'offre : elle trahit une offre déclarée au-dessus de celle de la clé. Un autre plafond appliqué par l'API sous la limite déclarée ne serait pas détecté.

## Fabriques

[`ClientFactory`][statflows.core.factory.ClientFactory], [`build_client`][statflows.core.factory.build_client], [`build_queries`][statflows.core.factory.build_queries], [`filter_codes`][statflows.core.factory.filter_codes] et [`codelist_frame`][statflows.core.factory.codelist_frame] transforment des spécifications déclaratives (de simples dictionnaires) en clients et en objets de requête. Les travaux de téléchargement peuvent ainsi se décrire dans des fichiers de configuration.

`ClientFactory` est une petite recette sérialisable, composée d'une cible et de ses options, qui construit un **nouveau** client à chaque appel. C'est l'objet à transmettre quand le client se crée ailleurs, par exemple dans un autre processus, dans un nœud de pipeline ou à partir d'une configuration YAML ou JSON.

- La cible est un alias de fournisseur (`"eurostat"`, `"oecd"`, `"comtrade"`, `"unsd"`) ou le chemin pointé de n'importe quel appelable (`"package.module.Name"` ou `"package.module:Name"`, par exemple un double de test).
- Tout est vérifié à la création de la fabrique et non au premier appel. La cible est importée, une option inconnue ou manquante lève `TypeError`, et une chaîne est convertie dans l'enum qu'attend le paramètre (`"v3"` ou `"V3"` donne `SDMXVersion.V3`).
- Les `credentials` (clés d'API...) sont transmis au client mais jamais affichés. Le `repr` n'en montre que le nombre.

```yaml
# conf/eurostat.yml
client:
  target: eurostat
  options:
    api_version: v3
    timeout: 120
```

```python
import yaml

from statflows import ClientFactory
from statflows.core.download import download_updates

with open("conf/eurostat.yml", encoding="utf-8") as f:
    config = yaml.safe_load(f)

factory = ClientFactory(**config["client"])
# ClientFactory('eurostat', options={'api_version': <SDMXVersion.V3: 'v3'>, 'timeout': 120})

with factory() as client:
    report = download_updates(
        client=client,
        queries=queries,
        connector=connector,
        structures_path="registries/eurostat_structures.json",
        last_download_path="registries/eurostat_last_download.json",
    )
```

Pour Comtrade, la clé d'abonnement se transmet comme un identifiant, par exemple `ClientFactory("comtrade", credentials={"subscription_key": key})`. Quand le client est nécessaire tout de suite, `build_client(provider, **options)` en est l'équivalent immédiat pour les alias de fournisseur. Ainsi, `build_client("comtrade")` est typé `ComtradeClient`.
