# Development

--8<-- "README.md:development"

## Documentation

The site is built with [MkDocs](https://www.mkdocs.org/) and the [Material](https://squidfunnel.github.io/mkdocs-material/) theme. The API reference is generated from the Google-style docstrings by [mkdocstrings](https://mkdocstrings.github.io/). The `docs.yml` workflow deploys it to GitHub Pages on every push to `main`.

```bash
uv sync --group docs
uv run mkdocs serve          # live preview on http://127.0.0.1:8000
uv run mkdocs build --strict # static build in site/ (fails on any warning)
```

The API pages under `docs/api/` are one-liners (`::: statflows.core.client.APIClient`). When a public symbol is added, its page must be created and listed in the `nav` of `mkdocs.yml`.

## Bilingual documentation

The pages that describe the package exist in English (`page.md`, the default language) and in French (`page.fr.md`). The `mkdocs-static-i18n` plugin publishes the site in English at the root and in French under `/fr/`. The API pages have no French version. The fallback to the default language publishes them in English in both versions of the site.

The English pages `index`, `getting-started`, `performance` and `development` reuse excerpts of the README. A change to the README must therefore be carried over to the French version of these pages.

The diagrams are draw.io files under `docs/assets/drawio/`, with one version per language (`<name>.drawio` and `<name>_fr.drawio`). Each draw.io page is 760 px wide and its text is at least 14 px tall. The following command exports a diagram to PNG at scale 2, which avoids blur.

```bash
draw.io.exe --export --format png --scale 2 --output docs/assets/images/<name>.png docs/assets/drawio/<name>.drawio
```

## Language conventions

- **Code comments** are written in French, in nominal style ("Vérification des arguments", not "Vérifier les arguments").
- **Docstrings** (Google style), the **README** and the **English pages** of the site are written in English.
- The **French pages** of the site are written in French, except the API pages, which stay in English.
