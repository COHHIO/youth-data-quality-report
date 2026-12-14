# Data Quality Report `{targets}` Refactor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the script-and-globals report with a `{targets}` pipeline that prepares all period-level data once, and a `report.qmd` that filters to one grantee and only calls summarise, plot, table, and check functions.

**Architecture:** `_targets.R` reads `_config.yml`, pulls `dm` once, and builds a population, prepared sources, a long `responses` table driven by an element registry, and check inputs, bundled into one `report_data` target. `report.qmd` reads `report_data`, filters it to the grantee's project IDs, runs the checks, and renders a binary response-rate summary, a checks scorecard, and per-element detail sections. `render_reports.R` loops `quarto::quarto_render()` over grantees.

**Tech Stack:** R, `{targets}`, `{dplyr}`/`{tidyr}`/`{purrr}`/`{stringr}`/`{tibble}`, `{cli}`, `{glue}`, `{yaml}`, `{ggplot2}`, `{gt}`, `{testthat}` (edition 3), `{ryha}`, Quarto with Typst.

**Spec:** [docs/superpowers/specs/2026-11-04-dq-report-targets-refactor-design.md](../specs/2026-11-04-dq-report-targets-refactor-design.md). Read it before starting; the element inventory and check inventory there are normative.

## Global Constraints

- Follow the Ketchbrook `r-conventions` skill on every line: `pkg::fn()` for every non-base call, no `library()` in `R/` (only `library(targets)` in `_targets.R`), named arguments, one argument per line once there are two, native pipe, `.by` not `group_by()`/`ungroup()`, no `transmute()`, `dplyr::case_when(.default = )`, roxygen block on every function with `@noRd`, `(Type)` prefixes on `@param`/`@return`, two blank lines between functions, `{cli}` for all errors, warnings, and messages.
- Air defaults: an empty `air.toml` at the repo root, 2-space indent, 80 characters.
- Prose in `.md`/`.qmd` is one line per paragraph (`markdown-authoring` skill).
- Response status labels are exactly `"Client provided a response"` and `"Missing data record"`. Standard non-response values are exactly `"Client doesn't know"`, `"Client prefers not to answer"`, `"Data not collected"`.
- Universes are exactly `"all_clients"`, `"adults"`, `"hoh_and_or_adult"`. Stages are exactly `"entry"` and `"exit"`, mapped from `data_collection_stage` values `"Project start"` and `"Project exit"`; every other `data_collection_stage` value is dropped.
- ID columns are `enrollment_id`, `personal_id`, `organization_id`. Project IDs are compared as character everywhere (`as.character()` on both sides).
- Duplicates per ID × stage keep the row with the latest `date_updated`.
- "All Grantees" is derived in code as the union of configured project IDs and has `is_all_grantees = TRUE`; it is never written in `_config.yml`.
- Tests never touch the database. Run all tests with `Rscript -e 'testthat::test_dir("tests/testthat")'`.
- New dependencies go in `postCreateCommand` in `.devcontainer/devcontainer.json`.

## Review Focus

- A grantee with no exits (or no entries) in the period must still render: every plot and table returns a "No … in this period" placeholder instead of erroring. Tests: Task 11 `plot_element_responses handles zero rows`, Task 12 `table_element_responses handles zero rows`.
- `{ryha}` returns many response columns as ordered factors with differing levels; binding or comparing them across elements must not error or silently drop values. Test: Task 7 `build_responses coerces factor columns`.
- `data_collection_stage` values other than start and exit (e.g. `"Project update"`, `"Annual assessment"`) must not create extra rows or duplicates. Test: Task 5 `prep_program_specific drops other stages`.
- `project_id` may be integer in YAML and character (or integer) in `dm`; filtering must match either way. Test: Task 10 `filter_report_data matches project ids across types`.
- Entries and exits dated exactly on the period start or end are inside the period. Test: Task 3 `build_population includes boundary dates`.

---

## Shared test fixture

Task 1 builds `make_fixture_dm()` and `make_fixture_config()` in `tests/testthat/helper-fixtures.R`. Every later task tests against them, so the expected values in later tasks depend on exactly this data. Columns not listed take `"No"` for response columns and `NA` otherwise. All tables carry `organization_id` and `date_updated`; program-specific tables carry `data_collection_stage`.

Period: `2026-07-01` to `2026-09-30`.

`project`: `1 "Project A"`, `2 "Project B"`, `3 "Project C"`, `4 "Project D"`.

`client`:

| personal_id | org | dob | ssn | ssn_data_quality | veteran_status |
| --- | --- | --- | --- | --- | --- |
| P1 | 10 | 2000-01-01 | 36-character string | Full SSN reported | No |
| P2 | 10 | 2015-01-01 | `"Data not collected"` | Full SSN reported | Data not collected |
| P3 | 20 | 2010-01-01 | 20-character string | Approximate or partial SSN reported | Data not collected |
| P4 | 10 | 1990-01-01 | 36-character string | Full SSN reported | No |
| P5 | 10 | `NA` | `"Data not collected"` | Data not collected | Data not collected |

`enrollment`:

| enrollment_id | personal_id | org | project | entry_date | household | relationship_to_ho_h | living_situation |
| --- | --- | --- | --- | --- | --- | --- | --- |
| E1 | P1 | 10 | 1 | 2026-07-05 | H1 | Self (head of household) | Rental |
| E2 | P2 | 10 | 1 | 2026-07-10 | H1 | Child | Data not collected |
| E3 | P3 | 20 | 2 | 2026-08-01 | H2 | Self (head of household) | Data not collected |
| E4 | P4 | 10 | 1 | 2026-05-01 | H3 | Self (head of household) | Rental |
| E5 | P5 | 10 | 3 | 2026-09-01 | H4 | Data not collected | Data not collected |
| E7 | P4 | 10 | 4 | 2025-01-01 | H5 | Self (head of household) | Rental |

`exit`: E4 `2026-07-20` (destination `"Rental"`, exchange_for_sex `"Yes"`, count_of_exchange_for_sex `"Data not collected"`, work_place_violence_threats `"No"`, workplace_promise_difference `"Yes"`, coerced_to_continue_work `"Data not collected"`); E1 `2026-10-15`; E9 / P9 / org 10 `2026-08-15` (no enrollment).

`income`: E1 Project start, any source `"Yes"`, total `0`, every source `"No"`, updated `2026-07-05`; the same E1 row again updated `2026-07-06`; E4 Project exit, any source `"Data not collected"`; E1 `"Project update"` row; E8 / P8 / org 10 Project start updated `2026-08-01` (no enrollment).

`benefits`: E1 Project start, benefits_from_any_source `"No"`, snap `"Yes"`, insurance_from_any_source `"Yes"`, medicaid `"Yes"`; E2 Project start, insurance_from_any_source `"Data not collected"`.

`disabilities`: E1 Project start `"Physical Disability"` `"Yes"`; E2 Project start `"Physical Disability"` `"Client doesn't know"`.

`domestic_violence`: E1 Project start, survivor `"Yes"`, when_occurred `"Client prefers not to answer"`, currently_fleeing `"No"`; E3 Project start, survivor `"No"`.

`education`, `employment`, `health`: one E1 Project start row each with valid values; employment `employed = "No"`, `not_employed_reason = "Data not collected"`.

`services`: E1 one row with `type_provided = "Case management"`.

`ethnicity` (keyed by person): P1 `"White"`; P2 `"Data not collected"` and `"Asian"`; P3 `"Data not collected"`; P4 `"White"`; P5 `"Data not collected"`.

`make_fixture_config()` returns the parsed form of:

```yaml
period: {start: 2026-07-01, end: 2026-09-30}
grantees:
  - name: Grantee A
    projects: [{id: 1, name: Project A}, {id: 2, name: Project B}]
  - name: Family & Community Services, Inc.
    projects: [{id: 4, name: Project D (old name)}, {id: 99, name: Ghost}]
```

It writes this to a temp file with `withr::local_tempfile()` and calls `read_config()`, so it is available from Task 2 on.

---

### Task 1: Scaffolding, dependencies, and test fixture

**Files:**
- Create: `air.toml` (empty), `R/aaa.R`, `tests/testthat/helper-source.R`, `tests/testthat/helper-fixtures.R`, `tests/testthat/test-aaa.R`
- Modify: `.devcontainer/devcontainer.json` (`postCreateCommand` list)

**Interfaces:**
- Produces: `id_columns()` → `c("enrollment_id", "personal_id", "organization_id")`; `standard_non_response_values()` → the three standard values; `response_label()` → `"Client provided a response"`; `missing_record_label()` → `"Missing data record"`; `make_fixture_dm()` → named list of tibbles as in *Shared test fixture*; `make_fixture_period()` → `list(start = as.Date("2026-07-01"), end = as.Date("2026-09-30"))`.

- [ ] **Step 1: Install and declare dependencies.** Add `"targets"`, `"testthat"`, `"cli"`, `"glue"`, `"purrr"`, `"stringr"`, `"tibble"`, `"yaml"`, `"scales"`, `"janitor"`, `"withr"` to `postCreateCommand`. Install now: `Rscript -e 'pak::pkg_install(c("targets", "testthat"))'`. Expected: both load with `requireNamespace()`.
- [ ] **Step 2: Write `tests/testthat/helper-source.R`** that sources every `R/*.R` file from the repo root (`testthat::test_path("..", "..", "R")`) with `purrr::walk()`.
- [ ] **Step 3: Write the failing test** `test-aaa.R`:

```r
test_that("constants have the exact labels", {
  expect_equal(id_columns(), c("enrollment_id", "personal_id", "organization_id"))
  expect_equal(
    standard_non_response_values(),
    c("Client doesn't know", "Client prefers not to answer", "Data not collected")
  )
  expect_equal(missing_record_label(), "Missing data record")
})

test_that("fixture dm has every table", {
  dm <- make_fixture_dm()
  expect_setequal(
    names(dm),
    c("project", "client", "enrollment", "exit", "income", "benefits",
      "disabilities", "domestic_violence", "education", "employment",
      "health", "services", "ethnicity")
  )
  expect_equal(nrow(dm$enrollment), 6)
})
```

- [ ] **Step 4: Run** `Rscript -e 'testthat::test_dir("tests/testthat")'`. Expected: FAIL, `id_columns` not found.
- [ ] **Step 5: Implement** the four constant functions in `R/aaa.R` and `make_fixture_dm()`, `make_fixture_period()` in `helper-fixtures.R`. Leave `make_fixture_config()` for Task 2.
- [ ] **Step 6: Run tests.** Expected: PASS.
- [ ] **Step 7: Commit** `air.toml`, `R/aaa.R`, `tests/`, `.devcontainer/devcontainer.json` — "Add test scaffolding, fixture, and shared constants".

### Task 2: Config reading

**Files:**
- Create: `R/config.R`, `tests/testthat/test-config.R`
- Modify: `tests/testthat/helper-fixtures.R` (add `make_fixture_config()`)

**Interfaces:**
- Produces:
  - `read_config(file)` → `list(period = list(start = Date, end = Date), grantees = list(...))`. Each grantee is `list(name = chr, projects = tibble(id = chr, name = chr), project_ids = chr, is_all_grantees = lgl)`. "All Grantees" is the **first** element.
  - `get_grantee(config, name)` → one grantee list.
  - `migrate_config_to_ids(file, dm)` → rewrites `file` in the new structure; returns (invisibly) a tibble `grantee`, `name` of names it could not resolve.

- [ ] **Step 1: Write failing tests:**
  - `read_config derives All Grantees`: first grantee name `"All Grantees"`, `is_all_grantees` `TRUE`, `project_ids` equal `c("1", "2", "4", "99")`.
  - `read_config parses the period`: `config$period$start == as.Date("2026-07-01")`.
  - `read_config rejects start after end` and `read_config rejects a project assigned to two grantees` and `read_config rejects a project without id`: `expect_snapshot(read_config(file = bad_file), error = TRUE)`.
  - `get_grantee matches names with punctuation`: `get_grantee(config, "Family & Community Services, Inc.")$project_ids == c("4", "99")`.
  - `get_grantee lists valid names on a miss`: `expect_snapshot(get_grantee(config, "Nope"), error = TRUE)`.
  - `migrate_config_to_ids resolves names`: given an old-format file (`organizations:` list with `programs:` names `"Project A"` and `"Missing Name"`) and `make_fixture_dm()`, the rewritten file reads back with project id `"1"`, and the returned tibble has one row, name `"Missing Name"`. The old-format "All Grantees" entry is dropped.
- [ ] **Step 2: Run** tests. Expected: FAIL.
- [ ] **Step 3: Implement** in `R/config.R`. `read_config()` uses `yaml::read_yaml()`, coerces IDs to character, validates with `cli::cli_abort()`. `migrate_config_to_ids()` writes with `yaml::write_yaml()`, prepending a `period:` block with placeholder dates taken from the current `render_reports.R` (`2026-07-01` / `2026-09-30`), and reports unresolved names with `cli::cli_warn()`.
- [ ] **Step 4: Run** tests. Expected: PASS; accept the new snapshots after reading them.
- [ ] **Step 5: Migrate the real config.** In the devcontainer R session with secrets: `migrate_config_to_ids(file = "_config.yml", dm = ryha::create_dm("prod"))`. Review the diff and the unresolved names with the user before committing; resolve or remove unresolved entries by hand.
- [ ] **Step 6: Commit** `R/config.R`, tests, snapshots, `_config.yml` — "Add config reading and migrate config to project IDs".

### Task 3: Population

**Files:**
- Create: `R/population.R`, `tests/testthat/test-population.R`

**Interfaces:**
- Consumes: `id_columns()`.
- Produces:
  - `build_population(dm, period)` → `list(entries = tibble, exits = tibble)`. Columns: `id_columns()`, `project_id` (chr), `household_id`, `age` (dbl, age at entry, floored years), `is_adult`, `is_hoh`, `is_hoh_and_or_adult` (each chr `"Yes"`/`"No"`/`"Unknown"`, rules as in current `R/02_process_data.R:48-80`). Entries: `entry_date` in period. Exits: `exit_date` in period **and** a matching enrollment (inner join to get `project_id` and flags).
  - `filter_universe(data, universe)` → rows of `data` in the universe; aborts with `{cli}` on an unknown universe.

- [ ] **Step 1: Write failing tests:**
  - `build_population selects entries in period`: entries `enrollment_id` setequal `c("E1", "E2", "E3", "E5")`; exits equal `"E4"`.
  - `build_population sets universe flags`: E1 `Yes/Yes/Yes`, E2 `No/No/No`, E3 `No/Yes/Yes`, E5 `Unknown/Unknown/Unknown` for `is_adult/is_hoh/is_hoh_and_or_adult`.
  - `build_population includes boundary dates`: with E2's `entry_date` set to `2026-07-01` and E4's `exit_date` set to `2026-09-30`, both are included.
  - `filter_universe keeps the right rows`: `"hoh_and_or_adult"` → `c("E1", "E3")`; `"adults"` → `"E1"`; `"all_clients"` → 4 rows; `"kids"` → `expect_snapshot(error = TRUE)`.
- [ ] **Step 2: Run** tests. Expected: FAIL.
- [ ] **Step 3: Implement** both functions in `R/population.R`.
- [ ] **Step 4: Run** tests. Expected: PASS.
- [ ] **Step 5: Commit** — "Add population builder and universe filter".

### Task 4: Config coverage check

**Files:**
- Modify: `R/config.R`, `tests/testthat/test-config.R`

**Interfaces:**
- Consumes: `build_population()`, `read_config()` output.
- Produces: `check_config_coverage(dm, config)` → tibble `issue`, `project_id`, `project_name`, `config_name`, `grantee`, `organization_id`, `probable_grantee`. Prints a `{cli}` summary with counts per issue; raises `cli::cli_warn()` when any `project_not_in_config` row exists. Ignores the derived "All Grantees" entry.

- [ ] **Step 1: Write failing tests** `check_config_coverage flags each issue`: on the fixture, rows (issue, project_id) are exactly `project_not_in_config/3` (with `probable_grantee == "Grantee A"`, `organization_id == "10"`), `config_project_not_found/99`, `config_name_mismatch/4` (with `project_name == "Project D"`, `config_name == "Project D (old name)"`), `config_project_inactive/4`. Wrap in `expect_warning()`.
- [ ] **Step 2: Run** tests. Expected: FAIL.
- [ ] **Step 3: Implement.** Activity = project appears in `build_population()` entries or exits. Probable grantee = among configured projects sharing the same `organization_id` (from `dm$enrollment`), the grantee with the most enrollments; `NA` when none. On the fixture, org 10 has 3 enrollments in Grantee A's project 1 and 1 in project 4, so the answer is Grantee A.
- [ ] **Step 4: Run** tests. Expected: PASS.
- [ ] **Step 5: Commit** — "Add config coverage check".

### Task 5: Sources

**Files:**
- Create: `R/sources.R`, `tests/testthat/test-sources.R`

**Interfaces:**
- Consumes: `id_columns()`, `build_population()` output.
- Produces:
  - `keep_latest_record(data, by)` → `data` with one row per `by`, keeping max `date_updated`; sets `attr(, "n_duplicates")` (int) to rows dropped.
  - `prep_program_specific(data)` → maps `data_collection_stage` to `stage`, drops other stages, applies `keep_latest_record(by = c(id_columns(), "stage"))`.
  - `prep_enrollment_client(dm)`, `prep_ethnicity(dm, entries)`, `prep_disabilities(dm)`, `prep_exit(dm)` per the spec's *Sources* table. `prep_enrollment_client()` returns `stage = "entry"` plus `age`, `age_grouped` (levels and labels as `R/02_process_data.R:57-70`), `ssn_length` (`"9 Digits"` / `"1 to 8 Digits"` / `"No Digits"`, rule as `R/02_process_data.R:94-98`). `prep_ethnicity()` returns entry rows with `n_ethnicities`, `n_missing`, and `has_valid_selection`. `prep_disabilities()` returns one column per disability type named `physical_disability`, `developmental_disability`, `chronic_health_condition`, `hiv_aids`, `mental_health_disorder`, `substance_use_disorder`. `prep_exit()` returns `stage = "exit"` plus `experienced_labor_exploitation`.
  - `build_sources(dm, population)` → named list with names `enrollment_client`, `ethnicity`, `disabilities`, `exit`, `income`, `benefits`, `education`, `employment`, `health`, `domestic_violence`.

- [ ] **Step 1: Write failing tests:**
  - `prep_program_specific keeps the latest duplicate`: income entry for E1 has one row with `date_updated == as.Date("2026-07-06")`; `attr(result, "n_duplicates") == 1`.
  - `prep_program_specific drops other stages`: no `"Project update"` row survives; `stage` values are a subset of `c("entry", "exit")`.
  - `prep_disabilities fills absent types`: E1 has `physical_disability == "Yes"` and `hiv_aids == "Data not collected"`; E3 has no row.
  - `prep_exit flags labor exploitation`: E4 `experienced_labor_exploitation == "Yes"`.
  - `prep_ethnicity collapses selections`: E2 `n_ethnicities == 1`, `n_missing == 1`, `has_valid_selection == "Client provided a response"`; E3 `has_valid_selection == "Data not collected"`.
  - `prep_enrollment_client computes ssn length`: E1 `"9 Digits"`, E2 `"No Digits"`, E3 `"1 to 8 Digits"`.
  - `build_sources returns every source`: names as above.
- [ ] **Step 2: Run** tests. Expected: FAIL.
- [ ] **Step 3: Implement** in `R/sources.R`.
- [ ] **Step 4: Run** tests. Expected: PASS.
- [ ] **Step 5: Commit** — "Add source preparation functions".

### Task 6: Element registry

**Files:**
- Create: `R/registry.R`, `tests/testthat/test-registry.R`

**Interfaces:**
- Produces:
  - `create_element_registry()` → tibble with the spec's registry columns, one row per element × stage, exactly the spec's *Element inventory* (element IDs are the source column names, except `"living_situation"` for both stages, `"ssn"` for SSN, `"date_of_birth"` for `age_grouped`, `"race_and_ethnicity"` for `has_valid_selection`). Built as a `tibble::tribble()` without the list-column, then `non_response_values` added with `dplyr::case_when()`-style overrides by element, defaulting to `standard_non_response_values()`.
  - `describe_element(registry, element)` → one chr sentence. Examples it must produce: `"veteran_status"` → `"This data element is collected at project start and is required for adults only."`; `"living_situation"` → `"This data element is collected at project start for heads of household and/or adults and at project exit for all clients."`; `"when_occurred"` → `"This data element is collected at project start for heads of household and/or adults whose Domestic Violence Survivor response is Yes."`.

- [ ] **Step 1: Write failing tests:**
  - `registry has one row per element and stage`: no duplicated `element`/`stage` pairs; `stage` ⊆ `c("entry", "exit")`; `universe` ⊆ the three universes.
  - `registry encodes the exceptions`: `ssn` non-response includes `"Approximate or partial SSN reported"`; `destination_safe_worker` equals `c("Worker does not know", "Data not collected")`; `relationship_to_ho_h` equals `"Data not collected"`; living situation exit row has `column == "destination"`, `universe == "all_clients"`.
  - `gated elements are out of the summary`: every row with non-`NA` `gate_column` has `in_summary == FALSE`.
  - `describe_element writes the sentence`: the three examples above.
- [ ] **Step 2: Run** tests. Expected: FAIL.
- [ ] **Step 3: Implement** in `R/registry.R`.
- [ ] **Step 4: Run** tests. Expected: PASS.
- [ ] **Step 5: Commit** — "Add data element registry".

### Task 7: Responses

**Files:**
- Create: `R/responses.R`, `tests/testthat/test-responses.R`

**Interfaces:**
- Consumes: `create_element_registry()`, `build_sources()`, `build_population()`, `filter_universe()`.
- Produces:
  - `build_responses(registry, sources, population)` → tibble `id_columns()`, `project_id`, `element`, `stage`, `response_status` (chr), `is_response` (lgl). Aborts listing bad registry rows when a `source` or `column` does not exist.
  - `summarise_response_rates(responses, registry)` → tibble `section`, `element`, `label`, `stage`, `n_response`, `n_total`, `pct_response`; `in_summary` rows only; `pct_response` is `0` when `n_total == 0`.
  - `summarise_population(population)` → one-row tibble `n_entries`, `n_households`, `n_adults_entry`, `n_hoh_and_or_adult_entry`, `n_exits`, `n_hoh_and_or_adult_exit`.

- [ ] **Step 1: Write failing tests** (fixture through `build_population()` and `build_sources()`):
  - `build_responses marks missing data records`: `income_from_any_source`/entry → E1 `"Client provided a response"`, E3 `"Missing data record"`, 2 rows.
  - `build_responses applies the universe`: `veteran_status`/entry → only E1.
  - `build_responses applies non-response overrides`: `ssn` → E1 and E2 response, E3 `"Approximate or partial SSN reported"`, E5 `"Data not collected"`.
  - `build_responses applies gates`: `when_occurred` → only E1, `"Client prefers not to answer"`; `coerced_to_continue_work` → only E4, `"Data not collected"`.
  - `build_responses handles absent sources`: `physical_disability`/entry → E1 response, E2 `"Client doesn't know"`, E3 and E5 `"Missing data record"`.
  - `build_responses coerces factor columns`: convert `sources$enrollment_client$veteran_status` and `sources$exit$destination` to factors with different levels; the call succeeds and `response_status` is character.
  - `build_responses rejects unknown columns`: a registry row with `column = "nope"` → `expect_snapshot(error = TRUE)`.
  - `summarise_response_rates computes rates`: income entry `n_response == 1`, `n_total == 2`, `pct_response == 0.5`; no gated elements present.
  - `summarise_population counts`: `n_entries == 4`, `n_households == 3`, `n_adults_entry == 1`, `n_hoh_and_or_adult_entry == 2`, `n_exits == 1`, `n_hoh_and_or_adult_exit == 1`.
- [ ] **Step 2: Run** tests. Expected: FAIL.
- [ ] **Step 3: Implement** in `R/responses.R` with `purrr::pmap()` over registry rows.
- [ ] **Step 4: Run** tests. Expected: PASS.
- [ ] **Step 5: Commit** — "Add long responses table and summaries".

### Task 8: Check inputs

**Files:**
- Create: `R/check_inputs.R`, `tests/testthat/test-check_inputs.R`

**Interfaces:**
- Consumes: `build_population()`, `build_sources()`.
- Produces:
  - `flag_any_source(data, any_source_column, source_columns)` → `data` plus `selected_one_or_more_sources` (`"Yes"`/`"No"`), computed without `rowwise()` (e.g. `dplyr::if_any()`).
  - `income_source_columns()`, `benefits_source_columns()`, `insurance_source_columns()` → the vectors in current `R/02_process_data.R:310-326, 359-366, 392-403`.
  - `build_check_inputs(dm, population, sources)` → named list:
    - `any_source`: tibble `area` (`"Income"`/`"Benefits"`/`"Health Insurance"`), `stage`, `id_columns()`, `project_id`, `any_source` (chr), `selected_one_or_more_sources`, `has_total_monthly_income` (income only, else `NA`). Rows: income and benefits for heads of household and/or adults, insurance for all clients, in period populations.
    - `services`: tibble `stage`, `id_columns()`, `project_id`, `has_service`, for heads of household and/or adults.
    - `enrollment_client`: entries joined to `sources$enrollment_client` (adds `project_id`).
    - `ethnicity`: entries joined to `sources$ethnicity`.
    - `duplicates`: tibble `source`, `stage`, `n_duplicates`.
    - `orphan_records`: tibble `source`, `id_columns()`; exits in period plus program-specific records with `date_updated` in period whose `enrollment_id` is not in `dm$enrollment`.
    - `record_match`: tibble `source`, `stage`, `id_columns()`, `project_id`, `has_record` (lgl); one row per population entry (and exit) × program-specific source (`income`, `benefits`, `disabilities`, `domestic_violence` (entry only), `education`, `employment`, `health`), for all clients.
    - `labor`: exits for heads of household and/or adults with `id_columns()`, `project_id`, `work_place_violence_threats`, `workplace_promise_difference`.

- [ ] **Step 1: Write failing tests:**
  - `any_source flags income`: income entry E1 has `any_source == "Yes"`, `selected_one_or_more_sources == "No"`, `has_total_monthly_income == "No"`.
  - `any_source flags benefits`: benefits entry E1 `any_source == "No"`, `selected_one_or_more_sources == "Yes"`.
  - `services flags enrollments`: entry E1 `"Yes"`, entry E3 `"No"`, exit E4 `"No"`.
  - `duplicates are counted`: row `source == "income"`, `stage == "entry"`, `n_duplicates == 1`.
  - `orphan records are found`: `source`/`enrollment_id` pairs exactly `exit/E9` and `income/E8`.
  - `record_match flags missing records`: income/entry rows with `has_record == FALSE` are exactly `E2`, `E3`, `E5`.
  - `labor holds exits`: one row, E4, `workplace_promise_difference == "Yes"`.
- [ ] **Step 2: Run** tests. Expected: FAIL.
- [ ] **Step 3: Implement** in `R/check_inputs.R`.
- [ ] **Step 4: Run** tests. Expected: PASS.
- [ ] **Step 5: Commit** — "Add check inputs".

### Task 9: Checks

**Files:**
- Create: `R/checks.R`, `tests/testthat/test-checks.R`

**Interfaces:**
- Consumes: `report_data` as produced by Task 10's `bundle_report_data()` (list with `population`, `responses`, `registry`, `check_inputs`, `period`). For this task's tests, build it inline with `list(population = ..., check_inputs = ...)` from the fixture.
- Produces:
  - `new_check(area, check, n_affected, n_total, pass_message, fail_message, element = NA_character_)` → one-row tibble `area`, `element`, `check`, `n_affected`, `n_total`, `status`, `message`. Messages are `glue::glue()` templates that may use `{n_affected}` and `{n_total}`.
  - `check_duplicate_enrollments()`, `check_household_heads()`, `check_duplicate_records()`, `check_missing_records()`, `check_orphan_records()`, `check_ethnicity_consistency()`, `check_ssn_consistency()`, `check_age_range()`, `check_hoh_age()`, `check_any_source_consistency()`, `check_services_provided()`: each takes `report_data` and returns rows from `new_check()`. Areas and checks as in the spec's *Inventory*. Wording follows the current report's ✅/❌ sentences, without the emoji.
  - `run_checks(report_data)` → all rows bound, ordered by the spec's area order.
  - `show_checks(checks, area)` → a markdown string, one line per check, `"✅ "`/`"❌ "` prefix plus `message`, joined with `"  \n"`; for use in `results: asis` chunks.

- [ ] **Step 1: Write failing tests** (expected `n_affected` on the fixture):
  - `new_check sets status and message`: `n_affected = 0` → `"pass"` with the pass template; `3` → `"fail"`, message contains `"3"`.
  - `check_household_heads`: no-head-of-household row `n_affected == 1` (H4); more-than-one row `0`.
  - `check_ssn_consistency`: `1` (E2).
  - `check_ethnicity_consistency`: `1` (E2).
  - `check_any_source_consistency`: Income entry "any source Yes, no source selected" `1` and "any source Yes, no total monthly income" `1`; Benefits entry "any source No, source selected" `1`; Health Insurance entry rows `0`.
  - `check_services_provided`: entry `1` of `n_total == 2`; exit `1` of `1`.
  - `check_duplicate_records`: income/entry `1`.
  - `check_missing_records`: income/entry `3` of `4`.
  - `check_orphan_records`: exits row `1`, program-specific row `1`; returns zero rows when `report_data$check_inputs$orphan_records` is `NULL`.
  - `check_age_range`: `0`; `check_hoh_age`: `0`, and `1` after setting P3's dob to `2015-01-01`.
  - `show_checks formats lines`: two rows (one pass, one fail) → string starting with `"✅ "` and containing `"  \n❌ "`.
- [ ] **Step 2: Run** tests. Expected: FAIL.
- [ ] **Step 3: Implement** in `R/checks.R`.
- [ ] **Step 4: Run** tests. Expected: PASS.
- [ ] **Step 5: Commit** — "Add data quality checks".

### Task 10: Report data and the pipeline

**Files:**
- Create: `R/report_data.R`, `_targets.R`, `tests/testthat/test-report_data.R`
- Modify: `.gitignore` (add `_targets/`)

**Interfaces:**
- Consumes: everything above.
- Produces:
  - `bundle_report_data(config, population, registry, responses, check_inputs)` → `list(period, population, registry, responses, check_inputs)`.
  - `filter_report_data(report_data, project_ids, is_all_grantees)` → same shape; filters `population$entries`, `population$exits`, `responses`, and every `check_inputs` table with a `project_id` column by `as.character(project_id) %in% as.character(project_ids)`; sets `check_inputs$orphan_records` to `NULL` unless `is_all_grantees`.
  - `_targets.R` targets exactly as the spec's *Pipeline* table. `dm` is `ryha::create_dm("prod")` with `config$period` referenced in the command so a period change invalidates it.

- [ ] **Step 1: Write failing tests:**
  - `filter_report_data keeps the grantee's projects`: project IDs `c("1", "2")` → entries `c("E1", "E2", "E3")`; no `responses` row has `project_id == "3"`.
  - `filter_report_data matches project ids across types`: integer `c(1L, 2L)` gives the same result as `c("1", "2")`.
  - `filter_report_data drops orphans unless all grantees`: `is_all_grantees = FALSE` → `NULL`; `TRUE` → 2 rows.
- [ ] **Step 2: Run** tests. Expected: FAIL.
- [ ] **Step 3: Implement** `R/report_data.R` and `_targets.R`.
- [ ] **Step 4: Run** tests. Expected: PASS.
- [ ] **Step 5: Run the pipeline** in the R session with secrets: `targets::tar_make()`. Expected: completes; `config_coverage` warns only for genuinely unmapped projects. Show `targets::tar_read(config_coverage)` to the user.
- [ ] **Step 6: Commit** — "Add report data bundle and targets pipeline".

### Task 11: Plots

**Files:**
- Create: `R/plots.R`, `tests/testthat/test-plots.R`

**Interfaces:**
- Consumes: `summarise_response_rates()`, `build_responses()` output, registry.
- Produces:
  - `report_palette()` → the list from current `R/00_constants.R`.
  - `status_colours(statuses)` → named chr: `"Client provided a response"` = `navy_blue`; `"Missing data record"` = `"grey60"`; other statuses take a yellow → red ramp (`yellow` … `red`) in this order: `"Client doesn't know"`, `"Client prefers not to answer"`, any other value, `"Data not collected"`.
  - `theme_report()` → a `ggplot2::theme_bw()`-based theme, Roboto, bottom legend.
  - `plot_response_rates(rates)` → ggplot: horizontal bars of `pct_response` per `label`, faceted by `stage` (Entry / Exit labels), elements ordered by lowest entry rate first, labels `"<pct> (<n_response>/<n_total>)"`.
  - `plot_element_responses(responses, registry, element)` → ggplot: one horizontal 100% stacked bar per stage present, filled by `response_status` with `status_colours()`, factor order response first then non-response values then missing record. Zero rows → a ggplot with only the text `"No records in this period"`.

- [ ] **Step 1: Write failing tests:**
  - `status_colours maps fixed statuses`: response → `"#07274A"`, missing → `"grey60"`.
  - `plot_response_rates returns a ggplot`: class `"ggplot"`; `ggplot2::layer_data(p)` has one row per `in_summary` element × stage present.
  - `plot_element_responses stacks statuses`: for `physical_disability`, entry bar data has 3 fill groups.
  - `plot_element_responses handles zero rows`: empty responses → ggplot whose single layer is a text layer with label `"No records in this period"`.
- [ ] **Step 2: Run** tests. Expected: FAIL.
- [ ] **Step 3: Implement** in `R/plots.R`.
- [ ] **Step 4: Run** tests. Expected: PASS.
- [ ] **Step 5: Commit** — "Add report plots".

### Task 12: Tables

**Files:**
- Create: `R/tables.R`, `tests/testthat/test-tables.R`

**Interfaces:**
- Consumes: `run_checks()` output, `build_responses()` output, registry, `check_inputs`.
- Produces (all return `gt_tbl`; inspect data with `x[["_data"]]`):
  - `style_gt(gt_tbl)` → Roboto, bold column labels (replaces repeated `gt::tab_options()` blocks).
  - `table_checks(checks)` → grouped by `area`, failures first, columns `check`, `status`, `n_affected`, `n_total`.
  - `table_element_responses(responses, registry, element)` → rows per `response_status` in plot order plus a `"Total"` row; columns `n_entry`, `pct_entry`, `n_exit`, `pct_exit` (exit columns only when the element has an exit row). Zero rows → a one-row table reading `"No records in this period"`.
  - `table_ssn_crosstab(check_inputs)` → `ssn_data_quality` × `ssn_length` counts, as current `report.qmd:76-94`.
  - `table_labor_crosstab(check_inputs)` → `work_place_violence_threats` × `workplace_promise_difference` counts from `check_inputs$labor`, as current `report.qmd:1311-1349`.
  - `table_services(check_inputs)` → as current `report.qmd:1423-1464`.

- [ ] **Step 1: Write failing tests:**
  - `table_checks puts failures first`: first row's `status == "fail"`.
  - `table_element_responses counts statuses`: `physical_disability` → `"Missing data record"` row has `n_entry == 2`; `"Total"` row `n_entry == 4`.
  - `table_element_responses handles zero rows`: empty responses → `nrow(x[["_data"]]) == 1`.
  - `table_ssn_crosstab counts`: row `"Full SSN reported"` has `"No Digits" == 1`.
  - `table_services summarises`: entry `n_without_service == 1`, exit `1`.
- [ ] **Step 2: Run** tests. Expected: FAIL.
- [ ] **Step 3: Implement** in `R/tables.R`.
- [ ] **Step 4: Run** tests. Expected: PASS.
- [ ] **Step 5: Commit** — "Add report tables".

### Task 13: Report, section files, and render script

**Files:**
- Modify: `report.qmd` (full rewrite), `render_reports.R` (full rewrite), `qmd/_01_01_introduction.qmd`
- Create: `qmd/_02_universal.qmd`, `qmd/_03_common.qmd`, `qmd/_04_rhy.qmd`
- Delete: `R/00_constants.R`, `R/01_utils.R`, `R/02_process_data.R`, `R/03_summarise_pct_responses.R`, `qmd/_01_02_responses_summary.qmd`, `qmd/_02_01_introduction.qmd` (fold its text into `report.qmd`)

**Interfaces:**
- Consumes: all `R/` functions; `targets::tar_read(report_data)`.

- [ ] **Step 1: Rewrite `report.qmd`.** YAML `params: grantee: "All Grantees"`. Setup chunk as in the spec's *Report → `report.qmd`*, wrapped so a missing `report_data` target aborts with `cli::cli_abort("Run {.code targets::tar_make()} before rendering.")`. Source `R/` with `purrr::walk()`. Subtitle uses `config$period`. Overview: introduction include, population sentence from `summarise_population()`, the denominator explanation (from current `qmd/_01_02_responses_summary.qmd:79-81`, adding *Missing data record*), `plot_response_rates()`, `table_checks()`. Keep the program-specific record-match prose from current `report.qmd:314-341`.
- [ ] **Step 2: Write the three section files.** Same heading hierarchy and order as current `report.qmd:65-1482`. Each element: the heading, `` `r describe_element(...)` ``, a `plot_element_responses()` chunk, a `table_element_responses()` chunk; special tables where the spec lists them; `show_checks()` (`results: asis`) at the end of each area. No inline `dplyr`. Remove the age histogram and heads-of-household-by-age chart.
- [ ] **Step 3: Rewrite `_01_01_introduction.qmd`** to use `grantee$name`, `grantee$projects$name`, and `summarise_population()` instead of globals.
- [ ] **Step 4: Rewrite `render_reports.R`**: `read_config()`, then `purrr::walk()` over `config$grantees` calling `quarto::quarto_render(input = "report.qmd", output_format = "typst", output_file = glue::glue("Data Quality Report - {name} - {start} to {end}.pdf"), execute_params = list(grantee = name))`.
- [ ] **Step 5: Delete the old files** listed above. Run `grep -rn "data_enrollment_client\|summary_params\|create_data_quality_table" --include=*.R --include=*.qmd .` Expected: no matches.
- [ ] **Step 6: Render two reports** after `targets::tar_make()`: `quarto::quarto_render(input = "report.qmd", execute_params = list(grantee = "All Grantees"))` and the same for one real grantee. Expected: both PDFs in `_output/`, no errors; open them and check every section has a chart and table.
- [ ] **Step 7: Run all tests.** Expected: PASS.
- [ ] **Step 8: Commit** — "Rewrite report on top of the targets pipeline".

### Task 14: Acceptance comparison and project notes

**Files:**
- Create: `CLAUDE.md`, `docs/superpowers/acceptance/2026-11-04-comparison.md`

- [ ] **Step 1: Render the old report** for one grantee and the same period from `main` in a separate worktree (`git worktree add ../dq-old main`), against the same `dm` (same day, `prod`).
- [ ] **Step 2: Compare** for every element and stage: old summary `n`/denominator vs new `n_response`/`n_total`, and old detail-table counts vs new. Record each difference in the comparison file and classify it as one of the spec's *Acceptance* categories. Any unclassified difference is a bug: stop and fix it in the owning task's code with a test.
- [ ] **Step 3: Write `CLAUDE.md`**: architecture (pipeline → `report_data` → report filter), commands (`targets::tar_make()`, single-report render, `render_reports.R`, tests, `targets::tar_read(config_coverage)`, `targets::tar_invalidate(dm)`), where to add a new element (one registry row), and the decisions from the spec's decision table.
- [ ] **Step 4: Remove the worktree** (`git worktree remove ../dq-old`).
- [ ] **Step 5: Commit** — "Add acceptance comparison and CLAUDE.md".
