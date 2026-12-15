# Développement

```bash
uv sync --all-extras
uv run pytest                        # toute la suite
uv run pytest tests/unit             # tests unitaires seuls (exécutables sur une installation minimale)
uv run pytest -m "not integration"   # exclut les tests contre des services simulés
uv run pytest --cov                  # avec le rapport de couverture (terminal)
uv run pytest --cov --cov-report=html   # rapport HTML dans htmlcov/
```

Les tests s'organisent en trois dossiers.

- `tests/unit/` contient les tests unitaires, qui reflètent le package (`core/`, `sources/`, `storage/json/`). Ils couvrent la logique pure et les entrées-sorties locales, sans service externe.
- `tests/integration/` contient les tests de bout en bout contre `moto` (S3) et un catalogue DuckLake sur fichier. Chaque test y est marqué `integration`.
- `tests/utils/` contient les fonctions et les classes de test partagées.

Les tests DuckLake sont ignorés à la collecte quand `duckdb` ou `dt_ducklake_manager` manquent, et les tests S3 quand `moto` manque.

## Documentation

Le site est construit avec [MkDocs](https://www.mkdocs.org/) et le thème [Material](https://squidfunnel.github.io/mkdocs-material/). La référence de l'API est générée à partir des docstrings au format Google par [mkdocstrings](https://mkdocstrings.github.io/). Le workflow `docs.yml` le déploie sur GitHub Pages à chaque push sur `main`.

```bash
uv sync --group docs
uv run mkdocs serve          # aperçu en direct sur http://127.0.0.1:8000
uv run mkdocs build --strict # construction statique dans site/ (échoue au moindre avertissement)
```

Les pages de l'API sous `docs/api/` tiennent en une ligne (`::: statflows.core.client.APIClient`). Quand une fonction ou une classe publique est ajoutée, il faut créer sa page et la lister dans le `nav` de `mkdocs.yml`.

## Documentation bilingue

Les pages qui décrivent le package existent en anglais (`page.md`, langue par défaut) et en français (`page.fr.md`). Le plugin `mkdocs-static-i18n` publie le site en anglais à la racine et en français sous `/fr/`. Les pages de l'API n'ont pas de version française. Le repli sur la langue par défaut les publie en anglais dans les deux versions du site.

Les pages anglaises `index`, `getting-started`, `performance` et `development` reprennent des extraits du README. Une modification du README doit donc être reportée dans la version française de ces pages.

Les schémas sont des fichiers draw.io sous `docs/assets/drawio/`, avec une version par langue (`<nom>.drawio` et `<nom>_fr.drawio`). Chaque page draw.io fait 760 px de large et le texte y mesure au moins 14 px. La commande suivante exporte un schéma en PNG à l'échelle 2, ce qui évite le flou.

```bash
draw.io.exe --export --format png --scale 2 --output docs/assets/images/<nom>.png docs/assets/drawio/<nom>.drawio
```

## Conventions de langue

- Les **commentaires de code** sont écrits en français, au style nominal (« Vérification des arguments » et non « Vérifier les arguments »).
- Les **docstrings** (style Google), le **README** et les **pages anglaises** du site sont écrits en anglais.
- Les **pages françaises** du site sont écrites en français, sauf les pages de l'API, qui restent en anglais.
