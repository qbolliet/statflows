"""UN Comtrade data client.

High-level client for querying UN Comtrade international-trade data and
converting responses to pandas DataFrames. Unlike Eurostat and OECD, UN
Comtrade does not follow the SDMX conventions, so this client calls the
Comtrade REST endpoints directly rather than building SDMX endpoints.

It inherits from :class:`~statflows.core.client.APIClient` for the
shared HTTP plumbing (retry session, ``close``) and mirrors the SDMX clients'
shape: configuration (rate limiter, structures) is loaded from
``parameters/comtrade.json``, and the automated bulk download lives in a
dedicated script (``scripts/download_comtrade.py``) rather than in the client.

The methodology is available at:
https://comtradeapi.un.org/files/v1/app/wiki/MethodologyGuideforComtradePlus.pdf
"""

# Importation des modules
# Modules de base
import json
import logging
import os
import re
from collections.abc import Hashable, Iterable
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

# Modules externes
import numpy as np
import pandas as pd
import requests
from requests.adapters import HTTPAdapter

# Modules du package
from ...core.client import APIClient, FreshnessCheckMixin
from ...core.rate_limiter import (
    CompositeRateLimiter,
    RateLimiter,
    RateLimitExceeded,
    build_rate_limiter,
)
from ...core.structures import DataflowStructure, DataflowStructureRegistry
from . import parsing
from .formats import (
    AGENCY_ID,
    DIMENSIONS,
    SUBDIVISION_ORDER,
    VALID_FREQUENCIES,
    api_arg_for,
    category_for,
)

if TYPE_CHECKING:
    from .queries import ComtradeQueryRequest

# Initialisation du logger
logger = logging.getLogger(__name__)


# Chargement des paramètres
with open(
    Path(__file__).parents[2] / "parameters" / "comtrade.json", encoding="utf-8"
) as f:
    PARAMETERS: dict[str, Any] = json.load(f)

# Message accompagnant le HTTP 429 d'un quota épuisé ou d'un débit dépassé
_QUOTA_MESSAGE = re.compile(r"rate limit (is )?exceeded", re.IGNORECASE)


# Exception levée lorsqu'un appel à l'API UN Comtrade échoue
def _is_flag_column(series: pd.Series) -> bool:
    """Tell whether a column is a boolean flag, nulls allowed.

    Args:
        series: Column to inspect.

    Returns:
        True for a bool dtype, or an object column whose non-null values are
        all booleans.
    """
    if pd.api.types.is_bool_dtype(series):
        return True
    non_null = series.dropna()
    return (
        series.dtype == object
        and not non_null.empty
        and all(isinstance(v, (bool, np.bool_)) for v in non_null)
    )


class ComtradeAPIError(RuntimeError):
    """Raised when a UN Comtrade API call fails.

    Args:
        message: Error message (includes the HTTP status when available).
        status_code: HTTP status code, ``None`` for network errors.
    """

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


# Classe de récupération des données de commerce international du UN Comtrade
class ComtradeClient(FreshnessCheckMixin, APIClient):
    """High-level client for UN Comtrade international-trade data.

    Fetches, subdivides (to respect the per-call record limit) and aggregates
    tariffline trade data from UN Comtrade, exposing an API homogeneous with the
    SDMX clients (:class:`EurostatClient`, :class:`OECDClient`).

    Args:
        base_url: UN Comtrade API base URL (used for the inherited HTTP
            session used for every call).
        timeout: Request timeout in seconds.
        subscription_key: Comtrade subscription key. Falls back to the
            ``COMTRADE_SUBSCRIPTION_KEY`` environment variable when ``None``.
        proxy: Proxy (``host:port``) used by the HTTP session.
        structure_registry: Optional registry for dataflow structures. When
            ``None`` a new registry is created and populated from the
            ``STRUCTURES`` section of ``parameters/comtrade.json``.
        rate_limiter: Optional rate limiter. When ``None`` and
            ``auto_load_rate_limit`` is ``True``, it is built from the limits of
            ``subscription`` in ``parameters/comtrade.json``.
        auto_load_rate_limit: Whether to load the rate limiter automatically.
        max_retries: Maximum number of HTTP retry attempts (inherited). The
            ``Retry-After`` header is ignored, so that a retry never sleeps for
            hours inside a request.
        backoff_factor: Backoff factor between retries (inherited).
        subscription: Plan of the subscription key, setting the rate limits and
            the per-call record limit: ``"free"`` (default; 500 calls per day,
            100,000 records), ``"premium_individual"`` (5,000 calls per day,
            250,000 records) or ``"premium_institutional"`` (no daily limit,
            250,000 records). All are limited to one call per second.
        rate_limit: Limits replacing those of the subscription, in the format
            of ``RATE_LIMIT`` (one ``{requests, unit, count}`` dict or a list).
            Ignored when ``rate_limiter`` is given.
        records_limit: Per-call record limit replacing that of the
            subscription.

    Raises:
        ValueError: If ``subscription`` is unknown, or ``rate_limit`` or
            ``records_limit`` is invalid.

    Examples:
        >>> client = ComtradeClient()
        >>> ComtradeClient(subscription="premium_individual").records_limit
        250000
        >>> # Métadonnées d'une catégorie de référence
        >>> reporters = client.get_metadata(category="reporter")  # doctest: +SKIP
        >>> # Données tariffline
        >>> df, meta = client.get_data(
        ...     reporters="FRA", products=["010121"],
        ...     periods="2023", frequency="annual",
        ... )  # doctest: +SKIP
    """

    # Nom du fichier de configuration (parité avec PROVIDER_CONFIG_NAME des clients SDMX)
    PROVIDER_CONFIG_NAME = "comtrade"

    # Échec de résolution de disponibilité mémorisé pour tout le run : le quota
    # journalier (500 appels) ne supporte pas de nouvelles tentatives répétées
    FRESHNESS_FAILURE_TTL = None

    # URL de base par défaut de l'API UN Comtrade
    DEFAULT_BASE_URL = "https://comtradeapi.un.org"

    # URL du registre des fichiers de référence (métadonnées)
    REFERENCES_URL = (
        "https://comtradeapi.un.org/files/v1/app/reference/ListofReferences.json"
    )

    # Initialisation
    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        timeout: int = 120,
        subscription_key: str | None = None,
        proxy: str | None = None,
        structure_registry: DataflowStructureRegistry | None = None,
        rate_limiter: RateLimiter | CompositeRateLimiter | None = None,
        auto_load_rate_limit: bool = True,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        subscription: str = "free",
        rate_limit: dict[str, Any] | list[dict[str, Any]] | None = None,
        records_limit: int | None = None,
    ) -> None:
        # Initialisation de la couche HTTP partagée (session, retry, close) et du
        # cache de fraîcheur (dates de publication par signature de disponibilité)
        super().__init__(
            base_url=base_url,
            timeout=timeout,
            max_retries=max_retries,
            backoff_factor=backoff_factor,
        )

        # Clé de souscription (argument ou variable d'environnement)
        self.subscription_key = (
            subscription_key
            if subscription_key is not None
            else os.getenv("COMTRADE_SUBSCRIPTION_KEY")
        )

        # Proxy optionnel (hôte:port) propagé à la session HTTP
        self.proxy = proxy
        if self._proxy_url is not None:
            self.session.proxies.update(
                {"http": self._proxy_url, "https": self._proxy_url}
            )

        # Vérification de l'abonnement et du plafond d'enregistrements
        subscriptions = PARAMETERS["SUBSCRIPTIONS"]
        if subscription not in subscriptions:
            raise ValueError(
                f"Unknown subscription '{subscription}': expected one of "
                f"{', '.join(subscriptions)}"
            )
        if records_limit is not None and records_limit <= 0:
            raise ValueError("records_limit must be positive")
        self.subscription = subscription
        self.records_limit: int = (
            records_limit
            if records_limit is not None
            else subscriptions[subscription]["LIMIT"]
        )

        # Limites explicites : une configuration invalide est une erreur, et non
        # un client sans limiteur
        if rate_limiter is None and rate_limit is not None:
            rate_limiter = build_rate_limiter(rate_limit)

        # Rate limiter (argument ou chargement automatique depuis la configuration)
        if auto_load_rate_limit and rate_limiter is None:
            rate_limiter = self._load_rate_limiter()
        self.rate_limiter: RateLimiter | CompositeRateLimiter | None = rate_limiter

        # Registre des structures (argument ou construction depuis les paramètres)
        if structure_registry is not None:
            self.structure_registry = structure_registry
        else:
            self.structure_registry = DataflowStructureRegistry()
            # Chargement des structures déclarées (pas d'endpoint de structure côté API)
            self.structure_registry.load_from_dict(PARAMETERS)

        # Compteur d'appels API (à des fins de logging uniquement ; le quota est
        # garanti par le rate limiter)
        self.api_calls = 0

        # Cache des métadonnées de référence par catégorie (None : registre des
        # catégories) : la construction des requêtes et la publication des
        # codelists partagent ainsi les mêmes appels réseau
        self._metadata_cache: dict[str | None, pd.DataFrame] = {}

    # ──────────────────────────────────────────────────────────────────
    # Chargement de la configuration
    # ──────────────────────────────────────────────────────────────────

    # Méthode de chargement du rate limiter depuis la configuration
    def _load_rate_limiter(
        self,
    ) -> RateLimiter | CompositeRateLimiter | None:
        """Build the rate limiter from the limits of the subscription.

        Its ``RATE_LIMIT`` entry is a list of ``{requests, unit, count}`` limits, so a
        :class:`CompositeRateLimiter` enforcing every limit simultaneously is
        returned (cf. :func:`build_rate_limiter`).

        Returns:
            A rate limiter, or ``None`` when no configuration is found.
        """
        # Extraction de la section RATE_LIMIT de l'abonnement
        config = PARAMETERS["SUBSCRIPTIONS"][self.subscription].get("RATE_LIMIT")
        if config is None:
            logger.debug("No RATE_LIMIT configuration found")
            return None
        try:
            logger.info(
                f"Loading rate limiter from parameters/{self.PROVIDER_CONFIG_NAME}.json"
            )
            return build_rate_limiter(config)
        except Exception as e:
            # Échec non bloquant de chargement
            logger.warning(f"Could not load rate limiter: {e}")
            return None

    # Méthode de création de la session, sans obéissance à l'en-tête Retry-After
    def _create_session(
        self, max_retries: int, backoff_factor: float
    ) -> requests.Session:
        """Create the retry session, ignoring the ``Retry-After`` header.

        On an exhausted quota, the header may ask to wait for hours: retries
        keep their short exponential backoff instead.

        Args:
            max_retries: Maximum number of retry attempts.
            backoff_factor: Backoff factor between retries.

        Returns:
            Configured requests Session object.
        """
        # Initialisation d'un session
        session = super()._create_session(max_retries, backoff_factor)
        # Remplacement de la stratégie de chaque adaptateur monté
        for adapter in session.adapters.values():
            http_adapter = cast(HTTPAdapter, adapter)
            http_adapter.max_retries = http_adapter.max_retries.new(
                respect_retry_after_header=False
            )
        return session

    # Propriété d'URL de proxy formatée pour la session HTTP
    @property
    def _proxy_url(self) -> str | None:
        """Proxy URL set on the HTTP session (``None`` when unset)."""
        # Aucun proxy → None ; sinon préfixe http://
        if self.proxy is None:
            return None
        return f"http://{self.proxy}"

    # Méthode auxiliaire de résolution de l'endpoint et des headers d'authentification
    def _auth(self, path: str) -> tuple[str, dict[str, str] | None]:
        """Return the endpoint and headers for an authenticated-or-public call.

        With a subscription key the ``/data/`` endpoint is used and the key is
        sent as a header (so that it never appears in URLs, logs or
        exceptions); without key the ``/public/`` endpoint is used.

        Args:
            path: Path below the access prefix (e.g. ``"v1/getDa/C/A/HS"``).

        Returns:
            Tuple ``(endpoint, headers)``.
        """
        if self.subscription_key is not None:
            return f"/data/{path}", {"Ocp-Apim-Subscription-Key": self.subscription_key}
        return f"/public/{path}", None

    # Méthode auxiliaire d'appel JSON à l'API
    def _get_json(
        self,
        endpoint: str,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        context: str = "Comtrade API call",
    ) -> Any:
        """GET ``endpoint`` and return the decoded JSON payload.

        Args:
            endpoint: Endpoint path or absolute URL.
            params: Query parameters (``None`` values are omitted).
            headers: Additional headers.
            context: Prefix of the error message.

        Returns:
            Decoded JSON payload.

        Raises:
            ComtradeAPIError: On a non-200 response (with its HTTP status) or
                a network error.
            RateLimitExceeded: On an HTTP 429 reporting an exceeded rate limit,
                once the retries are exhausted.
        """
        # Omission des paramètres non renseignés
        if params is not None:
            params = {key: value for key, value in params.items() if value is not None}

        try:
            response = self.get(endpoint, params=params, headers=headers)
        except requests.exceptions.HTTPError as e:
            # Remontée du statut HTTP et du corps (souvent vide sur une 500)
            status = e.response.status_code if e.response is not None else None
            reason = e.response.reason if e.response is not None else ""
            body = e.response.text.strip() if e.response is not None else ""
            # Quota épuisé : arrêt du run et non échec de la requête. Tout autre
            # refus (clé invalide comprise) reste une erreur
            if status == 429 and _QUOTA_MESSAGE.search(body):
                raise RateLimitExceeded(
                    f"{context} refused: HTTP 429 - {body[:500]}"
                ) from e
            raise ComtradeAPIError(
                f"{context} failed: HTTP {status} {reason}"
                f"{' - ' + body[:500] if body else ' (empty response body)'}",
                status_code=status,
            ) from e
        except requests.exceptions.RequestException as e:
            # Erreur réseau : pas de statut HTTP
            raise ComtradeAPIError(f"{context} failed: {e}") from e

        # Décodage (utf-8-sig : certains fichiers de référence ont un BOM)
        return json.loads(response.content.decode("utf-8-sig"))

    # Méthode auxiliaire d'application du rate limiter avant un appel API
    def _acquire(self) -> None:
        """Block until the rate limiter allows the next API call (if any)."""
        # Application du rate limiter si configuré
        if self.rate_limiter is not None:
            self.rate_limiter.acquire()

    # ──────────────────────────────────────────────────────────────────
    # Méthodes auxiliaires de preprocessing
    # ──────────────────────────────────────────────────────────────────

    # Méthode auxiliaire de preprocessing des codes
    def _preprocess_codes(
        self, codes: list[int] | list[str] | int | str | None
    ) -> str | None:
        """Preprocess country or product codes into the Comtrade CSV format.

        Args:
            codes: Single code or list of codes. Lists are joined with commas,
                integers are stringified, strings and ``None`` are returned
                unchanged.

        Returns:
            Comma-separated string of codes, or ``None``.

        Examples:
            >>> ComtradeClient._preprocess_codes(None, [1, 2, 3])
            '1,2,3'
            >>> ComtradeClient._preprocess_codes(None, "FRA")
            'FRA'
        """
        # Liste de codes → concaténation par des virgules
        if isinstance(codes, list):
            codes = ",".join([str(e) for e in codes])
        # Entier → conversion en chaîne
        elif isinstance(codes, int):
            codes = str(codes)
        # Chaîne ou None → renvoyé tel quel
        return codes

    # Méthode auxiliaire de validation d'une subdivision
    def _validate_subdivision(self, subdivision: str | None) -> bool:
        """Validate whether a parameter can be split into smaller requests.

        Args:
            subdivision: Comma-separated string with more than one value, or
                ``None``.

        Returns:
            ``True`` if ``None`` or containing multiple values, ``False``
            otherwise.

        Examples:
            >>> ComtradeClient._validate_subdivision(None, "USA,CAN,MEX")
            True
            >>> ComtradeClient._validate_subdivision(None, "USA")
            False
        """
        # None ou liste de plus d'un élément → divisible
        if subdivision is None:
            return True
        elif isinstance(subdivision, str):
            # Identification des différents items de la subdivision
            list_items = subdivision.split(",")
            return len(list_items) > 1
        else:
            return False

    # Méthode auxiliaire d'extraction des codes valides d'une catégorie
    def _extract_codes(self, category: str) -> list:
        """Extract valid codes for a reference category.

        Args:
            category: One of ``"flow"``, ``"reporter"``, ``"partner"`` or
                ``"cmd:HS"``.

        Returns:
            List of valid codes for the category.

        Raises:
            ValueError: If ``category`` is not supported.
        """
        # Extraction des métadonnées puis des codes (logique pure déléguée à parsing)
        df = self.get_metadata(category=category)
        return parsing.extract_codes(df, category)

    # ──────────────────────────────────────────────────────────────────
    # Récupération des données tariffline
    # ──────────────────────────────────────────────────────────────────

    # Méthode auxiliaire indiquant si une dimension peut être subdivisée
    def _can_subdivide(self, name: str, value: str | None) -> bool:
        """Tell whether a flow dimension can be split into smaller requests.

        A dimension is divisible when it carries several explicit values, or
        when it is unset (``None``) but its valid codes can be enumerated (its
        :data:`DIMENSIONS` ``category`` is not ``None``). Dimensions that are
        unset and cannot be enumerated (e.g. ``periods``, ``customs``, ``mot``)
        are not candidates.

        Args:
            name: Friendly dimension name (a key of :data:`DIMENSIONS`).
            value: Current value of the dimension (comma-separated or ``None``).

        Returns:
            ``True`` if the dimension can be subdivided, ``False`` otherwise.
        """
        # Valeur non divisible (un seul item)
        if not self._validate_subdivision(subdivision=value):
            return False
        # Valeur absente non énumérable (pas de catégorie de métadonnées)
        if value is None and category_for(name) is None:
            return False
        return True

    # Méthode auxiliaire de subdivision récursive d'une requête
    def _divide_request(
        self,
        subdivision: str,
        selection: dict[str, str | None],
        fixed: dict[str, object],
    ) -> tuple[pd.DataFrame, dict]:
        """Divide a request that exceeds the per-call record limit.

        Splits the requested values of ``subdivision`` into two halves and
        re-issues two recursive :meth:`get_data` calls, concatenating the
        results. Generic over every flow-defining dimension declared in
        :data:`DIMENSIONS`.

        Args:
            subdivision: Friendly dimension to split (a key of
                :data:`DIMENSIONS`).
            selection: Current values of the flow dimensions (friendly name →
                comma-separated value or ``None``).
            fixed: Non-dimensional parameters shared by both halves
                (``type_code``, ``classification``, ``frequency``, …).

        Returns:
            Tuple ``(DataFrame, request_metadata)`` combining both halves.

        Raises:
            ValueError: If ``subdivision`` is invalid or cannot be divided
                further.
        """
        # Vérification de la validité de la subdivision
        if subdivision not in DIMENSIONS:
            raise ValueError(
                f"Invalid subdivision : {subdivision}. "
                f"Should be one of {list(DIMENSIONS)}"
            )

        # Extraction des items sur lesquels effectuer la subdivision
        items = selection.get(subdivision)
        if not self._validate_subdivision(subdivision=items):
            raise ValueError(
                f"Unable to further truncate the request with selection : {selection}"
            )

        # Si None, requête des valeurs valides via la catégorie de métadonnées
        if items is None:
            category = category_for(subdivision)
            if category is None:
                raise ValueError(
                    f"Unable to request the valid values for '{subdivision}'"
                )
            list_items = self._extract_codes(category=category)
        else:
            list_items = items.split(",")

        # Construction des deux sous-listes
        mid = len(list_items) // 2
        list_items1, list_items2 = list_items[:mid], list_items[mid:]

        # Requêtes récursives sur chaque sous-liste (la dimension scindée est
        # surchargée, les autres paramètres sont propagés tels quels)
        df1, request_metadata1 = self.get_data(
            **{**fixed, **selection, subdivision: list_items1}  # type: ignore[arg-type]
        )
        df2, request_metadata2 = self.get_data(
            **{**fixed, **selection, subdivision: list_items2}  # type: ignore[arg-type]
        )

        # Concaténation des jeux de données
        df = pd.concat([df1, df2], axis=0, ignore_index=True)
        # Concaténation des métadonnées : seules les dimensions scindées sont
        # accolées, les paramètres fixes restent identiques
        request_metadata = {
            k: (
                f"{request_metadata1[k]},{request_metadata2[k]}"
                if k in DIMENSIONS
                else request_metadata1[k]
            )
            for k in request_metadata1.keys()
        }
        return df, request_metadata

    # Méthode auxiliaire de construction des périodes à partir du début et de la fin
    def _build_periods_from_boundaries(
        self,
        period_start: str | None,
        frequency: str,
        period_end: str | None = None,
    ) -> list[str]:
        # Initialisation des periods
        periods: list[str] = []

        # Construction des périodes
        if (period_start is not None) & (period_end is not None):
            periods = (
                pd.date_range(
                    start=cast(str, period_start),
                    end=cast(str, period_end),
                    freq="YS" if frequency == "annual" else "MS",
                )
                .strftime("%Y" if frequency == "annual" else "%Y%m")
                .tolist()
            )
        elif period_start is not None:
            periods = (
                pd.date_range(
                    start=period_start,
                    end=datetime.today(),
                    freq="YS" if frequency == "annual" else "MS",
                )
                .strftime("%Y" if frequency == "annual" else "%Y%m")
                .tolist()
            )

        return periods

    # Méthode auxiliaire d'un appel unique à l'API tariffline
    def _request_tariffline(
        self,
        typeCode: str,
        freqCode: str,
        clCode: str,
        maxRecords: int | None = None,
        format_output: str = "JSON",
        countOnly: bool | None = None,
        includeDesc: bool | None = None,
        **api_kwargs: str | None,
    ) -> pd.DataFrame:
        """Issue a single tariffline request and return it as a DataFrame.

        Builds the ``getTariffline`` request (``previewTariffline`` without
        subscription key) and sends it through :meth:`_get_json`, so failures
        raise with their HTTP status and are counted in ``stats_``.

        Args:
            typeCode: Trade type (``"C"`` or ``"S"``).
            freqCode: Frequency (``"A"`` or ``"M"``).
            clCode: Classification code (``"HS"``, …).
            maxRecords: Maximum number of records returned.
            format_output: Response format (only ``"JSON"`` is supported).
            countOnly: When ``True``, return only the record count.
            includeDesc: Whether to include the variables' descriptions.
            **api_kwargs: Flow dimensions keyed by their API argument name.

        Returns:
            DataFrame of the returned records (or of the count).

        Raises:
            ValueError: If ``format_output`` is not ``"JSON"``.
            ComtradeAPIError: On a non-200 response or a network error.
            RateLimitExceeded: If the provider quota is exhausted.
        """
        # Seul le JSON est supporté
        if (format_output or "JSON").upper() != "JSON":
            raise ValueError(
                f"Only JSON output is supported, got format_output={format_output!r}"
            )

        # Endpoint : données authentifiées avec clé, aperçu public sinon
        if self.subscription_key is not None:
            endpoint = f"/data/v1/getTariffline/{typeCode}/{freqCode}/{clCode}"
            # Clé transmise en header pour ne pas apparaître dans l'URL (logs, exceptions)
            headers = {"Ocp-Apim-Subscription-Key": self.subscription_key}
        else:
            endpoint = f"/public/v1/previewTariffline/{typeCode}/{freqCode}/{clCode}"
            headers = None

        # Paramètres de requête (noms attendus par l'API, valeurs None omises)
        query = {
            "reportercode": api_kwargs.get("reporterCode"),
            "flowCode": api_kwargs.get("flowCode"),
            "period": api_kwargs.get("period"),
            "cmdCode": api_kwargs.get("cmdCode"),
            "partnerCode": api_kwargs.get("partnerCode"),
            "partner2Code": api_kwargs.get("partner2Code"),
            "motCode": api_kwargs.get("motCode"),
            "customsCode": api_kwargs.get("customsCode"),
            "maxRecords": maxRecords,
            "format": "JSON",
            "countOnly": countOnly,
            "includeDesc": includeDesc,
        }

        # Requête (erreurs converties en ComtradeAPIError avec le statut HTTP)
        payload = self._get_json(
            endpoint,
            params=query,
            headers=headers,
            context=f"Comtrade tariffline call for period {query['period']}",
        )

        # Conversion de la réponse JSON en DataFrame
        if countOnly:
            return pd.DataFrame([{"count": payload["count"]}])
        return pd.json_normalize(payload["data"])

    # Méthode auxiliaire d'appel à l'API tariffline, période par période
    def _fetch_tariffline(
        self, api_kwargs: dict[str, str | None], **params: Any
    ) -> tuple[pd.DataFrame, bool]:
        """Call :meth:`_request_tariffline` once per requested period.

        Issuing one call per period applies the rate limiter before every HTTP
        call (a single multi-period call would be split server-side into
        bursts of calls → HTTP 429).

        Args:
            api_kwargs: Flow dimensions keyed by their API argument name
                (``period`` holds comma-separated periods or ``None``).
            **params: Remaining :meth:`_request_tariffline` arguments.

        Returns:
            Tuple ``(DataFrame, truncated)`` where ``truncated`` is ``True``
            when at least one call reached the per-call record limit
            (:attr:`records_limit`, or ``maxRecords`` when lower) or returned
            exactly the record limit of the free plan.

        Raises:
            ComtradeAPIError: If the API returns an error for any period.
        """
        # Découpage des périodes (None → un seul appel sans filtre de période)
        periods = api_kwargs.get("period")
        period_list = periods.split(",") if periods else [periods]

        # Plafond effectif d'une réponse : celui de l'abonnement, abaissé par
        # maxRecords. Un abonnement déclaré au-dessus de celui de la clé se
        # trahit par une réponse au plafond exact de l'offre gratuite
        max_records = params.get("maxRecords")
        limit = self.records_limit
        if max_records is not None:
            limit = min(limit, max_records)
        free_limit = PARAMETERS["SUBSCRIPTIONS"]["free"]["LIMIT"]

        frames, truncated = [], False
        for period in period_list:
            # Application du rate limiter avant chaque appel HTTP
            self._acquire()

            try:
                df = self._request_tariffline(
                    **{**api_kwargs, "period": period},  # type: ignore[arg-type]
                    **params,
                )
            finally:
                # Incrément du compteur d'appels API (y compris en cas d'échec)
                self.api_calls += 1

            # Un comptage tient en une ligne : jamais tronqué
            if not params.get("countOnly"):
                truncated |= len(df) >= limit or len(df) == free_limit
            frames.append(df)

        return pd.concat(frames, ignore_index=True), truncated

    # Méthode principale de récupération des données tariffline
    def get_data(
        self,
        flows: list[str] | str | None | None = ["M", "X"],
        products: list[int] | list[str] | int | str | None | None = None,
        reporters: list[int] | list[str] | int | str | None | None = None,
        partners: list[int] | list[str] | int | str | None | None = None,
        partners2: list[int] | list[str] | int | str | None | None = None,
        customs: list[str] | str | None | None = None,
        mot: list[str] | str | None | None = None,
        periods: list[str] | str | None | None = None,
        period_start: str | None | None = None,
        period_end: str | None | None = None,
        type_code: str = "C",
        classification: str = "HS",
        frequency: str = "annual",
        max_records: int | None = None,
        format_output: str = "JSON",
        count_only: bool | None = None,
        include_desc: bool = True,
    ) -> tuple[pd.DataFrame, dict]:
        """Fetch tariffline data from UN Comtrade.

        Issues one tariffline request per period (cf. :meth:`_fetch_tariffline`) and, when
        the response hits the per-call record limit (:attr:`records_limit`), recursively
        subdivides it over any flow-defining dimension declared in
        :data:`DIMENSIONS` until each chunk fits. All ``getTariffline``
        arguments are exposed (with sensible defaults) so callers are not boxed
        into a narrow set of requests.

        Args:
            flows: Trade flow codes (e.g. ``["M", "X"]``).
            products: Product codes.
            reporters: Reporter country codes.
            partners: Partner country codes.
            partners2: Secondary partner codes.
            customs: Customs procedure codes.
            mot: Mode-of-transport codes.
            periods: Explicit periods (``YYYY`` or ``YYYYMM``).
            period_start: Start period (used when ``periods`` is omitted).
            period_end: End period (used when ``periods`` is omitted).
            type_code: Trade type (``"C"`` commodities or ``"S"`` services).
            classification: Classification code (``"HS"``, ``"SITC"``, …).
            frequency: Data frequency (``'monthly'`` or ``'annual'``).
            max_records: Maximum number of records returned per call.
            format_output: Response format (``"JSON"`` or ``"CSV"``).
            count_only: When ``True``, return only the record count.
            include_desc: Whether to include the variables' descriptions.

        Returns:
            Tuple ``(DataFrame, request_metadata)`` where ``request_metadata``
            records the resolved request parameters.

        Raises:
            ValueError: If ``frequency`` is invalid.
            RateLimitExceeded: If the provider quota is exhausted, or if a
                quota wait would outlast the deadline of the run (a partially
                subdivided request is therefore never returned).

        Examples:
            >>> df, meta = client.get_data(
            ...     reporters="FRA", periods="2023", frequency="annual",
            ... )  # doctest: +SKIP
        """
        # Vérification de la cohérence des paramètres
        if frequency not in VALID_FREQUENCIES:
            raise ValueError(
                f"Invalid value for frequency : {frequency}. "
                f"Should be in {VALID_FREQUENCIES}"
            )

        # Mémorisation du nombre d'appels initial (pour le logging)
        initial_api_calls = self.api_calls

        # Preprocessing des périodes
        if isinstance(periods, list):
            periods = ",".join(periods)
        elif ((period_start is not None) & (period_end is not None)) | (
            period_start is not None
        ):
            periods = ",".join(
                self._build_periods_from_boundaries(
                    period_start=period_start,
                    frequency=frequency,
                    period_end=period_end,
                )
            )

        # Preprocessing des flux et des codes (pays, produits, douane, transport)
        selection: dict[str, str | None] = {
            "flows": self._preprocess_codes(codes=flows),
            "products": self._preprocess_codes(codes=products),
            "reporters": self._preprocess_codes(codes=reporters),
            "partners": self._preprocess_codes(codes=partners),
            "partners2": self._preprocess_codes(codes=partners2),
            "customs": self._preprocess_codes(codes=customs),
            "mot": self._preprocess_codes(codes=mot),
            "periods": periods,
        }

        # Paramètres non dimensionnels propagés aux sous-requêtes (périodes déjà
        # résolues : period_start/period_end neutralisés pour éviter la ré-expansion)
        fixed: dict[str, object] = {
            "type_code": type_code,
            "classification": classification,
            "frequency": frequency,
            "period_start": None,
            "period_end": None,
            "max_records": max_records,
            "format_output": format_output,
            "count_only": count_only,
            "include_desc": include_desc,
        }

        # Traduction des noms conviviaux vers les arguments de getTariffline
        api_kwargs = {api_arg_for(name): value for name, value in selection.items()}

        # Requête des données tariffline via la lib officielle (un appel par période)
        df, truncated = self._fetch_tariffline(
            api_kwargs=api_kwargs,
            typeCode=type_code,
            freqCode="A" if frequency == "annual" else "M",
            clCode=classification,
            maxRecords=max_records,
            format_output=format_output,
            countOnly=count_only,
            includeDesc=include_desc,
        )

        # Si la limite du nombre d'observations est atteinte, subdivision de la requête
        if truncated:
            # Première dimension divisible dans l'ordre de préférence
            subdivision = next(
                (
                    name
                    for name in SUBDIVISION_ORDER
                    if self._can_subdivide(name, selection.get(name))
                ),
                None,
            )
            if subdivision is not None:
                df, request_metadata = self._divide_request(
                    subdivision, selection, fixed
                )
            else:
                # Subdivision impossible : la requête est conservée telle quelle
                logger.warning(
                    "Unable to further truncate the request with selection : %s",
                    selection,
                )
                request_metadata = self._build_request_metadata(selection, fixed)
        else:
            # Pas de subdivision : construction des métadonnées de la requête
            request_metadata = self._build_request_metadata(selection, fixed)

        # Logging du nombre d'appels nécessaires pour finaliser la requête
        logger.info(
            "%d api calls needed to fetch tarifline data with selection : %s",
            self.api_calls - initial_api_calls,
            selection,
        )

        return df, request_metadata

    # Méthode auxiliaire de construction des métadonnées d'une requête
    @staticmethod
    def _build_request_metadata(
        selection: dict[str, str | None], fixed: dict[str, object]
    ) -> dict:
        """Build the metadata dictionary describing a resolved request.

        Args:
            selection: Resolved flow dimensions (friendly name → value).
            fixed: Resolved non-dimensional parameters.

        Returns:
            Dictionary of stringified request parameters.
        """
        # Sérialisation des dimensions puis des paramètres fixes
        metadata = {name: str(value) for name, value in selection.items()}
        metadata.update({name: str(value) for name, value in fixed.items()})
        return metadata

    # ──────────────────────────────────────────────────────────────────
    # Métadonnées et périodes
    # ──────────────────────────────────────────────────────────────────

    # Méthode de chargement des métadonnées d'une catégorie de référence
    def get_metadata(
        self,
        category: str | None | None = None,
        refresh: bool = False,
    ) -> pd.DataFrame:
        """Fetch metadata for a reference category from UN Comtrade.

        Results are cached per client and category: the registry of reference
        files and each category file are downloaded once, then served from
        memory (no rate-limiter slot is consumed on a cache hit).

        Args:
            category: Reference category. When ``None``, returns the registry
                of available categories.
            refresh: Bypass (and refresh) the cache.

        Returns:
            DataFrame with the metadata for the requested category (a copy:
            mutating it leaves the cache untouched).

        Raises:
            ValueError: If ``category`` is invalid.
            ComtradeAPIError: If the reference files cannot be retrieved.

        Examples:
            >>> categories = client.get_metadata()  # doctest: +SKIP
            >>> reporters = client.get_metadata(category="reporter")  # doctest: +SKIP
        """
        # Lecture du cache, sauf rafraîchissement explicite
        if not refresh and category in self._metadata_cache:
            return self._metadata_cache[category].copy()

        # Application du rate limiter avant l'appel API
        self._acquire()

        # Chargement du registre des références (mis en cache)
        if refresh or None not in self._metadata_cache:
            self._metadata_cache[None] = pd.json_normalize(
                self._get_json(
                    self.REFERENCES_URL, context="Comtrade reference list call"
                )["results"]
            )
        metadata_index = self._metadata_cache[None]

        # Catégorie non spécifiée → registre des méta-données
        if category is None:
            return metadata_index.copy()

        # Catégorie inconnue → erreur avec les modalités valides
        matches = metadata_index[metadata_index["category"] == category]
        if matches.empty:
            raise ValueError(
                f"Invalid 'category' : {category}. To get further information, "
                f"run with category=None. 'category' should be in "
                f"{metadata_index['category'].tolist()}."
            )

        # Requête du fichier de la catégorie
        data = self._get_json(
            matches["fileuri"].iloc[0],
            context=f"Comtrade reference call for category {category}",
        )
        self._metadata_cache[category] = pd.json_normalize(data["results"])
        return self._metadata_cache[category].copy()

    # Méthode de récupération d'une codelist avec ses libellés
    def get_codelist(
        self,
        category: str,
        refresh: bool = False,
        keep_metadata: bool = False,
    ) -> pd.DataFrame:
        """Return the valid codes of a reference category with their labels.

        Built from :meth:`get_metadata`, whose cache is shared with the query
        building (``_extract_codes``): no extra network call once the
        category was used to split queries.

        Args:
            category: ``"flow"``, ``"reporter"``, ``"partner"`` or ``"cmd:HS"``
                (the ``codelist`` of the dimensions declared in
                ``parameters/comtrade.json``).
            refresh: Bypass (and refresh) the metadata cache.
            keep_metadata: Append the remaining metadata columns (ISO codes,
                ``isGroup``…).

        Returns:
            DataFrame with ``code``, ``label`` and, for ``cmd:HS``, ``parent``.

        Raises:
            ValueError: If ``category`` is not supported.

        Examples:
            >>> products = client.get_codelist("cmd:HS")  # doctest: +SKIP
            >>> products.columns.tolist()  # doctest: +SKIP
            ['code', 'label', 'parent']
        """
        # Extraction des métadonnées
        metadata = self.get_metadata(category=category, refresh=refresh)
        # Parsing des listes
        return parsing.build_codelist(metadata, category, keep_metadata=keep_metadata)

    # Méthode auxiliaire de validation du format d'une période
    def _validate_date(self, period: str | int) -> str:
        """Validate and format a date period string.

        Args:
            period: Period to validate (``YYYY``, ``YYYY-MM`` or
                ``YYYY-MM-DD``).

        Returns:
            Validated date string (``YYYY-MM-DD``).

        Raises:
            ValueError: If the period format is invalid.

        Examples:
            >>> ComtradeClient._validate_date(None, "2023")
            '2023-01-01'
            >>> ComtradeClient._validate_date(None, "2023-06")
            '2023-06-01'
        """
        # Conversion en chaîne et remplacement des caractères non numériques par '-'
        period = str(period)
        period = re.sub(r"\D", "-", period.strip())

        # La période doit avoir au minimum quatre chiffres (année)
        if len(period) < 4:
            raise ValueError("Period must be at least 4 digits long")

        # Complétion de la chaîne jusqu'à une longueur de 10 (YYYY-MM-DD)
        if len(period) == 4:
            period += "-01-01"
        elif len(period) == 7:
            period += "-01"
        elif len(period) != 10:
            raise ValueError(
                "Period must be in the format YYYY or YYYY-MM or YYYY-MM-DD"
            )
        return period

    # Méthode de construction des périodes valides
    def get_valid_periods(
        self,
        periods: list[str] | str | None | None = None,
        period_start: str | None | None = None,
        period_end: str | None | None = None,
        frequency: str | None = "monthly",
    ) -> list[str]:
        """Generate the list of valid periods for trade-data requests.

        Args:
            periods: Explicit periods to intersect with the valid range.
            period_start: Start period (``YYYY``, ``YYYY-MM`` or
                ``YYYY-MM-DD``).
            period_end: End period.
            frequency: Data frequency (``'monthly'`` or ``'annual'``).

        Returns:
            List of valid periods in the API format (``YYYY`` or ``YYYYMM``).

        Raises:
            ValueError: If ``frequency`` is invalid.
        """
        # Vérification de la cohérence des paramètres
        if frequency not in VALID_FREQUENCIES:
            raise ValueError(
                f"Invalid value for frequency : {frequency}. "
                f"Should be in {VALID_FREQUENCIES}"
            )

        # Résolution des bornes de la plage (1962 → aujourd'hui par défaut)
        start = (
            self._validate_date(period=1962)
            if period_start is None
            else self._validate_date(period=period_start)
        )
        end = (
            datetime.today()
            if period_end is None
            else self._validate_date(period=period_end)
        )

        # Construction du champ des périodes valides
        valid_periods = (
            pd.date_range(
                start=start,
                end=end,
                freq="YS" if frequency == "annual" else "MS",
            )
            .strftime("%Y" if frequency == "annual" else "%Y%m")
            .tolist()
        )

        # La période en cours n'est jamais complète : retrait du dernier élément
        valid_periods = valid_periods[:-1]

        # Intersection avec les périodes en argument si renseignées
        if periods is not None:
            valid_periods = np.intersect1d(valid_periods, periods).tolist()

        return valid_periods

    # ──────────────────────────────────────────────────────────────────
    # Seam de téléchargement incrémental
    # ──────────────────────────────────────────────────────────────────

    # Méthode de récupération de la disponibilité des données tariffline
    def get_tariffline_data_availability(
        self,
        reporters: list[int] | list[str] | int | str | None | None = None,
        periods: list[str] | str | None | None = None,
        frequency: str = "annual",
        type_code: str = "C",
        classification: str = "HS",
    ) -> pd.DataFrame:
        """Fetch the tariffline-data availability for reporters and periods.

        Calls the ``getDaTariffline`` endpoint. Used by :meth:`fetch_updates`
        to compare each release's ``lastReleased`` date with the last recorded
        download and decide whether a (reporter, period) couple must be
        refreshed.

        Args:
            reporters: Reporter codes (``None`` for all reporters).
            periods: Periods to check (``YYYY`` or ``YYYYMM``).
            frequency: Data frequency (``'annual'`` or ``'monthly'``).
            type_code: Trade type (``'C'`` or ``'S'``).
            classification: Classification code (``'HS'``, ...).

        Returns:
            DataFrame with one row per available (reporter, period) dataset
            (``period``, ``reporterCode``, ``lastReleased``, ...).

        Raises:
            ComtradeAPIError: If the API returns an error.
        """
        # Preprocessing des codes
        reporters = self._preprocess_codes(codes=reporters)
        if isinstance(periods, list):
            periods = ",".join([str(p) for p in periods])

        # Application du rate limiter avant l'appel API
        self._acquire()

        # Requête de la disponibilité des données tariffline
        freq_code = "A" if frequency == "annual" else "M"
        endpoint, headers = self._auth(
            f"v1/getDaTariffline/{type_code}/{freq_code}/{classification}"
        )
        try:
            payload = self._get_json(
                endpoint,
                params={"reportercode": reporters, "period": periods},
                headers=headers,
                context="Comtrade tariffline availability call",
            )
        finally:
            # Incrément du compteur d'appels API (y compris en cas d'échec)
            self.api_calls += 1
        return pd.json_normalize(payload["data"])

    # Implémentation du point d'extension : clé de fraîcheur
    def _freshness_key(self, query: "ComtradeQueryRequest") -> tuple:
        """Return the availability signature of a query.

        Period, frequency, type, classification and reporters: everything the
        availability call depends on, and nothing of the product batch, so the
        many (period, product-batch) queries sharing a period trigger a single
        availability call.

        Args:
            query: Comtrade query request.

        Returns:
            Availability signature (also the key of :attr:`_availability_cache`).
        """
        return (
            str(query.periods),
            query.frequency,
            query.type_code,
            query.classification,
            None
            if query.reporters is None
            else ",".join(map(str, cast(Iterable[Any], query.reporters))),
        )

    # Implémentation du point d'extension : date de dernière publication
    def _fetch_last_update(self, query: "ComtradeQueryRequest") -> datetime | None:
        """Return the most recent ``lastReleased`` date for a query's period.

        Args:
            query: Comtrade query request whose period is inspected.

        Returns:
            The most recent publication instant across the queried reporters,
            truncated to the microsecond, or ``None`` when no reporter has a
            release date.

        Raises:
            ComtradeAPIError: If the availability call fails.
        """
        # Disponibilité tariffline (tous les reporters de la requête) pour la période
        availability = self.get_tariffline_data_availability(
            reporters=query.reporters,
            periods=query.periods,
            frequency=query.frequency,
            type_code=query.type_code,
            classification=query.classification,
        )
        # Dates de publication par reporter
        released = parsing.parse_availability_last_released(availability)
        dates = [value for value in released.values() if value is not None]
        # Date de publication la plus récente sur l'ensemble des reporters,
        # tronquée à la microseconde : un datetime ne porte pas les
        # nanosecondes des dates Comtrade à 7 décimales (sans troncature,
        # to_pydatetime émet un UserWarning)
        return (
            pd.to_datetime(max(dates), utc=True).floor("us").to_pydatetime()
            if dates
            else None
        )

    # Cache de disponibilité : nom historique du cache de fraîcheur
    @property
    def _availability_cache(self) -> dict[Hashable, datetime | None]:
        """Release dates cached per availability signature (same dict object)."""
        return self._freshness_cache

    # Méthode de résolution de la date de dernière publication d'une période
    def _period_last_released(self, query: "ComtradeQueryRequest") -> datetime | None:
        """Return the most recent ``lastReleased`` date for a query's period.

        Historical entry point of the release-date lookup, now backed by the
        per-run cache of :class:`FreshnessCheckMixin`: one availability call per
        signature (see :meth:`_freshness_key`), a failure being non-fatal and
        remembered for the run.

        Args:
            query: Comtrade query request whose period is inspected.

        Returns:
            The most recent publication instant across the queried reporters,
            or ``None`` when the availability could not be resolved.
        """
        return super()._query_last_update(query)

    # Résolution mise en cache routée par le point d'entrée historique
    def _query_last_update(self, query: "ComtradeQueryRequest") -> datetime | None:
        """Resolve the release date through :meth:`_period_last_released`.

        Args:
            query: Comtrade query request.

        Returns:
            Same as :meth:`_period_last_released`.
        """
        # Passage par le nom historique : un remplacement de
        # _period_last_released reste pris en compte par fetch_updates
        return self._period_last_released(query)

    # Implémentation du point d'extension : journalisation d'une période sautée
    def _log_no_update(
        self,
        query: "ComtradeQueryRequest",
        since: datetime,
        last_update: datetime,
    ) -> None:
        """Log that a period was not republished since the last download.

        A republished period is re-pulled in full (``n_observations`` is
        ignored for Comtrade); an unchanged one is skipped and logged here.

        Args:
            query: Skipped Comtrade query.
            since: Previous download instant of the query.
            last_update: Most recent release date of the period.
        """
        # Construction des périodes de la requête
        periods = None
        if query.periods is not None:
            periods = query.periods
        elif ((query.period_start is not None) & (query.period_end is not None)) | (
            query.period_start is not None
        ):
            period_list = self._build_periods_from_boundaries(
                period_start=query.period_start,
                frequency=query.frequency,
                period_end=query.period_end,
            )
            periods = f"{period_list[0]}-{period_list[-1]}"

        # Logging
        logger.info(
            "%s / %s / %s / %s : no republication since %s",
            query.dataflow,
            periods,
            query.reporters,
            query.products,
            since.isoformat(),
        )

    # Méthode d'exécution d'un objet requête
    def execute_query(self, query: "ComtradeQueryRequest") -> pd.DataFrame:
        """Execute a :class:`ComtradeQueryRequest` and return its DataFrame.

        Maps the query selection fields onto :meth:`get_data` and discards the
        request metadata, returning only the DataFrame for symmetry with the
        SDMX clients' ``execute_query``.

        Tariffline rows sharing the same primary key are not true duplicates and
        are aggregated into one row: the measures declared in the ``MEASURES``
        section of ``parameters/comtrade.json`` are summed (a group whose values
        are all missing stays missing), boolean flags are combined with a
        logical *or* (an aggregate is estimated as soon as one of its parts is),
        and every other column keeps its first non-missing value.

        Args:
            query: Comtrade query request.

        Returns:
            DataFrame with the retrieved data, one row per primary key.
        """
        # Délégation à get_data avec les champs de sélection de la requête
        df, _ = self.get_data(
            flows=query.flows,
            products=query.products,
            reporters=query.reporters,
            partners=query.partners,
            partners2=query.partners2,
            customs=query.customs,
            mot=query.mot,
            periods=query.periods,
            period_start=query.period_start,
            period_end=query.period_end,
            type_code=query.type_code,
            classification=query.classification,
            frequency=query.frequency,
            max_records=query.max_records,
            format_output=query.format.value.upper(),
            count_only=query.count_only,
            include_desc=query.include_desc,
        )

        # Dans la documentation de comtrade, il est spécifié que les duplicats n'en sont pas vraiment et peuvent être agrégés (cf https://uncomtrade.org/docs/what-is-tariffline-data/)
        # Agrégation selon les clés primaires du flux
        # Réponse vide (aucune donnée publiée) : rien à agréger, pas de colonnes
        if df.empty:
            return df
        # Extraction des noms de colonnes correspondant aux clés primaires
        # (les colonnes *Desc sont absentes lorsque include_desc=False)
        dimension_keys = [
            d.name
            for d in self.resolve_query_structure(query=query).dimensions
            if d.name in df.columns
        ]
        # Répartition des colonnes hors clé selon leur règle d'agrégation
        non_keys = [c for c in df.columns if c not in dimension_keys]
        measures = [c for c in non_keys if c in PARAMETERS["MEASURES"]]
        flags = [c for c in non_keys if c not in measures and _is_flag_column(df[c])]
        others = [c for c in non_keys if c not in measures and c not in flags]

        # Agrégation : mesures sommées (un groupe entièrement manquant reste
        # manquant au lieu de devenir 0), indicateurs combinés par « ou »,
        # attributs constants dans la clé réduits à leur première valeur
        grouped = df.groupby(dimension_keys, sort=False, dropna=False)
        parts = []
        if measures:
            parts.append(grouped[measures].sum(min_count=1))
        if flags:
            # « ou » sur les indicateurs ; un groupe entièrement nul reste nul
            nullable = [c for c in flags if df[c].isna().any()]
            strict = [c for c in flags if c not in nullable]
            if strict:
                parts.append(grouped[strict].any())
            if nullable:
                as_boolean = df[nullable].astype("boolean")
                parts.append(
                    as_boolean.groupby(
                        [df[k] for k in dimension_keys], sort=False, dropna=False
                    ).max()
                )
        if others:
            parts.append(grouped[others].first())
        aggregated = (
            pd.concat(parts, axis=1)
            if parts
            else pd.DataFrame(index=grouped.size().index)
        )

        # Restauration des clés en colonnes et de l'ordre d'origine des colonnes
        return aggregated.reset_index()[list(df.columns)]

    # Méthode de résolution de la structure d'une requête
    def resolve_query_structure(
        self, query: "ComtradeQueryRequest"
    ) -> DataflowStructure:
        """Resolve the dataflow structure backing a query (for primary keys).

        Args:
            query: Comtrade query request.

        Returns:
            The :class:`DataflowStructure` of the query's dataflow.
        """
        # Délégation à get_structure avec les identifiants de la requête
        return self.get_structure(dataflow=query.dataflow, agency=query.agency)

    # Méthode d'extraction de la structure d'un dataflow
    def get_structure(
        self, dataflow: str, agency: str = AGENCY_ID
    ) -> DataflowStructure:
        """Return the structure of a Comtrade dataflow.

        UN Comtrade has no structure endpoint, so the structure is read from the
        registry, which is populated from ``parameters/comtrade.json``. A
        dataflow absent from that file is rejected rather than guessed: the
        structure defines the primary key of the target table.

        Args:
            dataflow: Logical dataflow identifier (e.g. ``"C_A_HS"``).
            agency: Maintaining agency (default: ``"COMTRADE"``).

        Returns:
            The resolved :class:`DataflowStructure`.

        Raises:
            ValueError: If the dataflow is not declared in
                ``parameters/comtrade.json``.
        """
        # Recherche dans le registre avant toute construction
        cached = self.structure_registry.get(agency, dataflow)
        if cached is not None:
            return cached

        # Construction depuis les paramètres déclarés (ValueError si absent) et mise en cache
        structure = parsing.build_structure_from_parameters(agency, dataflow)
        self.structure_registry.register(structure)
        return structure

    # ──────────────────────────────────────────────────────────────────
    # Fermeture des ressources
    # ──────────────────────────────────────────────────────────────────

    # Méthode de fermeture de la connexion HTTP
    def close(self) -> None:
        """Close the HTTP session and release resources."""
        # Fermeture de la session héritée d'APIClient
        super().close()
        logger.info("Comtrade client closed")
