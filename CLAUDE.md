# Youth Data Quality Report

Quarterly HMIS data quality report for COHHIO youth grantees, one Typst PDF per grantee plus "All Grantees". The report evaluates response completeness: each data element is split into *Client provided a response* (all valid values merged) and its non-response categories.

## Architecture

```
_config.yml ──► _targets.R (period-level, all projects) ──► report_data target
                                                              │
report.qmd (param: grantee) ── filter_report_data() once ─────┘
render_reports.R ── loops quarto::quarto_render() over grantees
```

- `_targets.R` pulls `dm` once (`pull_dm()`), builds the population, the prepared sources, the long `responses` table, and the check inputs, and bundles them into `report_data`.
- `report.qmd` and `qmd/*.qmd` only call functions: `read_report_data()`, `filter_report_data()`, `run_checks()`, `show_element()`, `show_checks()`, and the `plot_*()`/`table_*()` functions. No inline wrangling.
- `R/` holds every function, one topic per file: `config.R`, `database.R`, `render.R`, `population.R`, `sources.R`, `registry.R`, `responses.R`, `check_inputs.R`, `checks.R`, `report_data.R`, `plots.R`, `tables.R`, and `aaa.R` (shared constants).

## Commands

All R runs inside the devcontainer. The database needs the Bitwarden secrets, which the VS Code R terminal injects; from a shell, use `bws run --project-id "$BWS_PROJECT_ID" -- Rscript <script.R>` (inline `-e` code breaks `bws run`).

- Build the pipeline: `targets::tar_make()`
- Check the config against the data: `targets::tar_read(config_coverage)`
- Pull fresh data within the same period: `targets::tar_invalidate(dm)`, then `targets::tar_make()`
- Render one report: `render_report(grantee_name = "Zepf Center", period = config$period)` (examples in the `if (FALSE)` block of `render_reports.R`; use `"All Grantees"` for the combined report)
- Render every report: `source("render_reports.R")`
- Run the tests: `Rscript -e 'testthat::test_dir("tests/testthat")'`

## Decisions a reader could not infer from the code

- **The element registry is the single list of data elements.** `create_element_registry()` has one row per element and stage with its source column, universe, optional gate, and non-response values. To add or change an element, edit one row there and add its section to the matching `qmd/` file.
- **Responses start from the population.** A client who is required to answer but has no record gets *Missing data record*, so summary rates and detail tables share one denominator. Gated follow-ups only include clients whose gate answer matches.
- **The grantee config is keyed by `project_id`.** Names in `_config.yml` are labels; `check_config_coverage()` flags renames, unknown IDs, and active projects missing from the config. "All Grantees" is derived (the union of configured projects), never written in the file.
- **Duplicates keep the latest `date_updated`.** HMIS files carry no information date. Dropped duplicates are counted as a check.
- **Orphan records** (no matching enrollment) cannot be attributed to a project, so they appear only in the "All Grantees" report.
- **`ryha::create_dm()` needs `{ryha}` attached** (it refers to `CountyCodes` without a namespace); `pull_dm()` handles this.
- **The Typst template makes blocks unbreakable.** `report.qmd` lifts that only around the checks scorecard so the long table can continue on the next page.
- **Status colours** in `status_colours()` were checked with a colour-vision validator; keep them fixed so a status has the same colour in every chart.
- **Tests** source `R/` via `tests/testthat/helper-source.R`, which also sets testthat edition 3 and `NOT_CRAN` because there is no `DESCRIPTION`. Tests use the fixture in `helper-fixtures.R` and never touch the database.
