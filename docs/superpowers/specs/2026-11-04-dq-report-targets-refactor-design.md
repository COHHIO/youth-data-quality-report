# Data Quality Report: `{targets}` Refactor — Design

Date: 2026-11-04
Status: Draft, awaiting review

## Goal

Restructure the Youth Data Quality Report so that all data preparation runs once in a `{targets}` pipeline and `report.qmd` only filters to one grantee and presents results. The report evaluates data quality by collapsing each data element into *valid response* vs. its specific non-response categories; the distribution of valid values is out of scope.

Success looks like:

- The variable list lives in one place (an element registry) instead of three (`summary_params`, `column_config`, and ~60 copied report chunks).
- The report contains function calls only, no inline `dplyr` wrangling and no `cat()` check logic.
- The database is read once per pipeline run, and rendering a single grantee's report does not recompute anything.
- The report opens with a visual summary (binary response rates and a checks scorecard), followed by per-element detail sections that break down the non-responses.
- All R code follows the Ketchbrook `r-conventions` skill (namespaced calls, named arguments one per line, `.by`, roxygen on every function, `{cli}` errors, Air formatting).

## Decisions made during brainstorming

| Topic | Decision |
| --- | --- |
| Scope of `{targets}` | The pipeline prepares data; rendering stays a script (`render_reports.R`) so a single report can be rendered during development. |
| Grantee split | The pipeline produces period-level, record-level data for all projects. The report filters once to the grantee's projects at the top, then calls summarise/plot/check functions. No per-grantee targets. |
| Summary chart | Binary only: response vs. non-response per element. Non-response categories are broken down only in the detail sections. |
| Detail sections | A stacked bar per element (entry and exit) plus a compact count table. |
| Checks | One tidy checks table feeds both a scorecard in the summary and the in-context pass/fail lists in each detail section. No response-rate threshold flag for now. |
| Config | `_config.yml` holds the period and the grantee → project mapping, keyed by `project_id` with `project_name` kept as a readable label. "All Grantees" is derived in code as the union of configured projects. |
| Config coverage | A `check_config_coverage()` function and a `config_coverage` target report projects missing from the config and stale config entries. |
| Missing data records | Responses are built from the population (entries/exits in period) left-joined to each source, so an enrollment with no data record appears as a *Missing data record* non-response. Summary and detail use the same denominator. |
| Duplicate data records | When a source has more than one record per enrollment × stage, keep the most recent by `date_updated` (the tables carry no information date) and count the duplicates as a check. |
| Orphan data records | Data records in the period whose enrollment ID does not exist in `dm$enrollment` are reported only in the "All Grantees" report. |
| Age charts | The age histogram and the heads-of-household-by-age chart are removed. Their useful signal becomes checks (impossible age, head of household younger than 14). |

## Architecture

```
_config.yml (period + grantees)
        │
_targets.R ── period-level, all projects ──────────────────────────────
  config_file ─► config ─► dm  (ryha::create_dm("prod"), read once)
                        ─► config_coverage
  dm + config ─► population       entries/exits in period, tagged with
                                  project_id and universe flags
  element_registry                tribble, one row per element × stage
  dm + population ─► sources      named list of prep_*() outputs
  registry + sources + population ─► responses   (long)
  dm + population ─► check_inputs  record-level tables for checks
  all of the above ─► report_data  named list bundling them
────────────────────────────────────────────────────────────────────────
report.qmd (param: grantee)
  report_data <- targets::tar_read(report_data) |>
    filter_report_data(project_ids = grantee$project_ids)
  checks <- run_checks(report_data = report_data)
  Overview: population counts, plot_response_rates(), table_checks()
  Details:  describe_element() + plot_element_responses()
            + table_element_responses() per element, show_checks() per area
render_reports.R: read_config() → loop quarto::quarto_render()
```

The pipeline does the expensive and complex work once. The report does the cheap per-grantee work (filter, count, draw).

## Configuration

### `_config.yml`

```yaml
period:
  start: 2026-07-01
  end: 2026-09-30

grantees:
  - name: Community Action Council of Columbiana
    projects:
      - id: 1234
        name: Columbiana - Community Action Agency of Columbiana - ODH Youth HP
```

`project_id` is the filter key. `name` is a label checked against the data. "All Grantees" is not in the file.

### Functions (`R/config.R`)

- `read_config(file)` parses the YAML, validates it, and appends the derived "All Grantees" entry (the union of all configured project IDs). Validation, via `cli::cli_abort()`: period dates parse and start ≤ end; every project has an `id`; no project ID is assigned to two grantees.
- `get_grantee(config, name)` returns one grantee's entry (name and `project_ids`). An unknown name aborts with the list of valid names.
- `check_config_coverage(dm, config)` returns a tibble with one row per discrepancy and prints a `{cli}` summary:

| `issue` | Meaning |
| --- | --- |
| `project_not_in_config` | A project with entries or exits in the period that no grantee lists. Shown with its `organization_id` and a *probable grantee*: the grantee that other projects with the same `organization_id` already map to. |
| `config_project_not_found` | A configured project ID that does not exist in `dm$project`. |
| `config_name_mismatch` | The ID exists but its `project_name` differs from the label in the config (a rename). |
| `config_project_inactive` | A configured project with no entries or exits in the period. Informational. |

- `migrate_config_to_ids(file, dm)` is a one-off helper that resolves the current name-based config to project IDs, writes the new structure, and lists names it could not resolve. It is run once, its output reviewed and committed, and it can then be deleted.

The `config_coverage` target raises `cli::cli_warn()` when any `project_not_in_config` rows exist, so `tar_make()` surfaces them without failing. From the console: `targets::tar_read(config_coverage)`; after editing `_config.yml`, `targets::tar_make(config_coverage)`.

## Pipeline (`_targets.R`)

`_targets.R` calls `library(targets)`, sources `R/`, and defines these targets:

| Target | Built by | Notes |
| --- | --- | --- |
| `config_file` | `"_config.yml"` | `format = "file"`, so edits invalidate downstream targets. |
| `config` | `read_config()` | |
| `dm` | `ryha::create_dm("prod")` | Depends on `config$period`, so it re-runs when the period changes. Refresh within a period with `targets::tar_invalidate(dm)`. |
| `config_coverage` | `check_config_coverage()` | Warns on unmapped projects. |
| `population` | `build_population()` | See below. |
| `element_registry` | `create_element_registry()` | |
| `sources` | `build_sources()` | Named list of `prep_*()` outputs. |
| `responses` | `build_responses()` | |
| `check_inputs` | `build_check_inputs()` | |
| `report_data` | `bundle_report_data()` | The single object the report reads. |

### Population (`R/population.R`)

`build_population(dm, period)` returns a list with `entries` and `exits`: one row per enrollment entering (or exiting) in the period, keyed by `enrollment_id, personal_id, organization_id`, with `project_id`, `household_id`, `is_adult`, `is_hoh`, and `is_hoh_and_or_adult`. Exits get `project_id` from `dm$enrollment`. Adult and head-of-household flags are computed as today (age at entry; `relationship_to_ho_h`). A universe filter keeps rows whose flag is `"Yes"`; `"Unknown"` is excluded, as today.

Universes: `all_clients`, `adults` (`is_adult == "Yes"`), `hoh_and_or_adult` (`is_hoh_and_or_adult == "Yes"`).

## Element registry (`R/registry.R`)

`create_element_registry()` returns a `tibble::tribble()` with one row per element × stage. Columns:

| Column | Type | Meaning |
| --- | --- | --- |
| `element` | chr | Element ID (snake case). Shared by an element's entry and exit rows. |
| `label` | chr | Display name. |
| `section` | chr | `"Universal"`, `"Common program-specific"`, or `"RHY"`. Drives ordering. |
| `stage` | chr | `"entry"` or `"exit"`. |
| `source` | chr | Name of the prepared source in `sources`. |
| `column` | chr | Column in that source. |
| `universe` | chr | `"all_clients"`, `"adults"`, or `"hoh_and_or_adult"`. |
| `gate_column` | chr | Optional. Restricts the universe to records where this column equals `gate_value`. |
| `gate_value` | chr | Optional. |
| `non_response_values` | list | Defaults to *Client doesn't know*, *Client prefers not to answer*, *Data not collected*. |
| `in_summary` | lgl | `FALSE` for gated follow-ups. |

Every gate is a single `column == value` test. The one OR case is handled by a derived flag in its prep function.

### Element inventory

Universe abbreviations: *all* = all clients, *adults* = adults, *hoh/a* = heads of household and/or adults. *Std* = the three standard non-response values.

| Section | Element | Stage(s) | Source → column | Universe | Gate | Non-response | Summary |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Universal | SSN | entry | enrollment_client → `ssn_data_quality` | all | | Std + *Approximate or partial SSN reported* | yes |
| Universal | Date of Birth | entry | enrollment_client → `age_grouped` | all | | *Data not collected* | yes |
| Universal | Race and Ethnicity | entry | ethnicity → `has_valid_selection` | all | | *Data not collected* | yes (new) |
| Universal | Veteran Status | entry | enrollment_client → `veteran_status` | adults | | Std | yes |
| Universal | Relationship to Head of Household | entry | enrollment_client → `relationship_to_ho_h` | all | | *Data not collected* | yes |
| Universal | Living Situation | entry | enrollment_client → `living_situation` | hoh/a | | Std | yes |
| Universal | Living Situation | exit | exit → `destination` | all | | Std | yes |
| Common | Income from Any Source | entry, exit | income → `income_from_any_source` | hoh/a | | Std | yes |
| Common | Benefits from Any Source | entry, exit | benefits → `benefits_from_any_source` | hoh/a | | Std | yes |
| Common | Health Insurance | entry, exit | benefits → `insurance_from_any_source` | all | | Std | yes |
| Common | Physical, Developmental, Chronic Health, HIV/AIDS, Mental Health, Substance Use (6 elements) | entry, exit | disabilities → one column each | all | | Std | yes |
| Common | Domestic Violence Survivor | entry | domestic_violence → `domestic_violence_survivor` | hoh/a | | Std | yes |
| Common | When Occurred | entry | domestic_violence → `when_occurred` | hoh/a | `domestic_violence_survivor == "Yes"` | Std | no |
| Common | Currently Fleeing | entry | domestic_violence → `currently_fleeing` | hoh/a | `domestic_violence_survivor == "Yes"` | Std | no |
| RHY | Referral Source | entry | enrollment_client → `referral_source` | hoh/a | | Std | yes |
| RHY | Last Grade Completed | entry, exit | education → `last_grade_completed` | hoh/a | | Std | yes |
| RHY | School Status | entry, exit | education → `school_status` | hoh/a | | Std | yes |
| RHY | Employed | entry, exit | employment → `employed` | hoh/a | | Std | yes |
| RHY | Employment Type | entry, exit | employment → `employment_type` | hoh/a | `employed == "Yes"` | *Data not collected* | no |
| RHY | Not Employed Reason | entry, exit | employment → `not_employed_reason` | hoh/a | `employed == "No"` | *Data not collected* | no |
| RHY | General, Dental, Mental Health Status; Pregnancy Status (4 elements) | entry, exit | health → one column each | hoh/a | | Std | yes |
| RHY | Former Ward Child Welfare | entry | enrollment_client → `former_ward_child_welfare` | hoh/a | | Std | yes |
| RHY | Former Ward Juvenile Justice | entry | enrollment_client → `former_ward_juvenile_justice` | hoh/a | | Std | yes |
| RHY | Exchange for Sex | exit | exit → `exchange_for_sex` | hoh/a | | Std | yes |
| RHY | Count of Exchange for Sex | exit | exit → `count_of_exchange_for_sex` | hoh/a | `exchange_for_sex == "Yes"` | Std | no |
| RHY | Asked or Forced to Exchange for Sex | exit | exit → `asked_or_forced_to_exchange_for_sex` | hoh/a | `exchange_for_sex == "Yes"` | Std | no |
| RHY | Workplace Violence Threats | exit | exit → `work_place_violence_threats` | hoh/a | | Std | yes |
| RHY | Workplace Promise Difference | exit | exit → `workplace_promise_difference` | hoh/a | | Std | yes |
| RHY | Coerced to Continue Work | exit | exit → `coerced_to_continue_work` | hoh/a | `experienced_labor_exploitation == "Yes"` | Std | no |
| RHY | Project Completion Status | exit | exit → `project_completion_status` | hoh/a | | Std | yes |
| RHY | Counseling Received | exit | exit → `counseling_received` | hoh/a | | Std | yes |
| RHY | Destination Safe (Client) | exit | exit → `destination_safe_client` | hoh/a | | Std | yes |
| RHY | Destination Safe (Worker) | exit | exit → `destination_safe_worker` | hoh/a | | *Worker does not know*, *Data not collected* | yes |

This inventory reproduces the current report's elements and universes. Changing a universe or non-response rule is a one-line registry edit.

## Sources (`R/sources.R`)

`build_sources(dm, population)` returns a named list. Every element is one row per enrollment × stage, keyed by `enrollment_id, personal_id, organization_id`, with a `stage` column (`"entry"` / `"exit"`) and the source's columns as-is. Each prep function also returns the number of duplicate records it dropped, as an attribute read by `build_check_inputs()`.

| Source | Function | Special handling |
| --- | --- | --- |
| `enrollment_client` | `prep_enrollment_client()` | Join enrollment and client; compute `age`, `age_grouped`, `ssn_length`. Entry stage only. |
| `ethnicity` | `prep_ethnicity()` | `dm$ethnicity` is keyed by person, not enrollment: summarise selections per `personal_id, organization_id`, collapse to `has_valid_selection` (*Client provided a response* / *Data not collected*), then join to entries to give one row per enrollment. Entry stage only. |
| `disabilities` | `prep_disabilities()` | `distinct()`, pivot to one column per disability type, fill absent types with *Data not collected* (as today). |
| `exit` | `prep_exit()` | Add `experienced_labor_exploitation` = `work_place_violence_threats == "Yes"` or `workplace_promise_difference == "Yes"`. |
| `income`, `benefits`, `education`, `employment`, `health`, `domestic_violence` | `prep_program_specific()` | Map `data_collection_stage` to `stage`. |

Duplicate rule: where more than one record exists for an enrollment × stage, keep the most recent by `date_updated`. The count of dropped records feeds a check.

## Responses (`R/responses.R`)

`build_responses(registry, sources, population)` maps over registry rows (`purrr::pmap()`) and binds the results. For each row:

1. Take `population$entries` or `population$exits` per `stage`, filtered to `universe`.
2. Left-join the source (filtered to the stage) on the three ID columns.
3. If the row has a gate, keep only records where `gate_column == gate_value`.
4. Classify: a missing join → *Missing data record*; a value in `non_response_values` → that value; anything else → *Client provided a response*.

Output columns: `enrollment_id`, `personal_id`, `organization_id`, `project_id`, `element`, `stage`, `response_status` (chr), `is_response` (lgl).

For gated elements, an enrollment with no data record cannot satisfy the gate, so it is excluded from the follow-up's universe. Its absence is already reported by the gate element and the record-match checks.

## Checks (`R/checks.R`)

### Shape

Every check returns rows with columns `area`, `element` (optional), `check`, `n_affected`, `n_total`, `status`, `message`. `new_check(area, element, check, n_affected, n_total, pass_message, fail_message)` builds a row: `status` is `"pass"` when `n_affected == 0`, otherwise `"fail"`, and `message` is rendered with `glue::glue()` from the matching template.

`run_checks(report_data)` calls every `check_*()` function and binds the rows. It runs in the report after the grantee filter.

### Inventory

| Area | Check | Function |
| --- | --- | --- |
| Integrity | Duplicate enrollment IDs | `check_duplicate_enrollments()` |
| Integrity | Households with no head of household | `check_household_heads()` |
| Integrity | Households with more than one head of household | `check_household_heads()` |
| Integrity | Exits in the period with no matching enrollment (All Grantees only, since such an exit has no `project_id`) | `check_orphan_records()` |
| Integrity | Duplicate data records dropped, per source × stage | `check_duplicate_records()` |
| Record match | Enrollments / exits with no data record, per source × stage | `check_missing_records()` |
| Record match | Program-specific data records updated in the period whose enrollment ID is not in `dm$enrollment` (All Grantees only) | `check_orphan_records()` |
| Race and Ethnicity | *Data not collected* selected alongside valid selections | `check_ethnicity_consistency()` |
| SSN | `ssn_data_quality` inconsistent with SSN length (e.g. *Full SSN reported* without 9 digits; *Data not collected* with digits) | `check_ssn_consistency()` |
| Date of Birth | Age below 0 or above 100 | `check_age_range()` |
| Relationship to Head of Household | Heads of household younger than 14 | `check_hoh_age()` |
| Income | Any source = Yes and no source selected; any source = No and a source selected; any source = Yes and no total monthly income; any source = No and a total monthly income (entry and exit) | `check_any_source_consistency()` |
| Benefits | Any source = Yes and no source selected; any source = No and a source selected (entry and exit) | `check_any_source_consistency()` |
| Health Insurance | Same as Benefits (entry and exit) | `check_any_source_consistency()` |
| Services | Heads of household and/or adults with no service record (entry and exit) | `check_services_provided()` |

Fixes a bug in the current code: `check_record_match()` anti-joins data records to enrollments that `process_program_specific_data_element()` had already semi-joined, so the "data records don't match an enrollment" check could never fail. `check_orphan_records()` replaces it with a check against the unfiltered `dm$enrollment`.

### Check inputs (`R/check_inputs.R`)

`build_check_inputs(dm, population, sources)` returns the record-level tables the checks need, each tagged with `project_id` where the record can be attributed to a project:

- Income, benefits, and insurance detail with `selected_one_or_more_sources` and (income only) `has_total_monthly_income`, via one `flag_any_source()` helper with the source column vectors defined once.
- Services by enrollment (`has_service`), for heads of household and/or adults at entry and exit.
- SSN fields and age from `enrollment_client`.
- Ethnicity selection counts per person.
- Household composition per `household_id`.
- Duplicate-record counts from the prep functions.
- Orphan records, computed in the pipeline against the unfiltered `dm$enrollment`: exits in the period and program-specific records with `date_updated` in the period whose enrollment ID is not in `dm$enrollment`. They have no `project_id`, so they are reported only in "All Grantees".

### Filtering (`R/report_data.R`)

`filter_report_data(report_data, project_ids, is_all_grantees)` filters every project-tagged table to `project_ids`. Orphan records are kept only when `is_all_grantees` is `TRUE`.

## Report

### `report.qmd`

Parameters: `grantee` (a name from `_config.yml`, including "All Grantees"). The period comes from the config.

Setup chunk:

```r
config <- read_config(file = "_config.yml")
grantee <- get_grantee(
  config = config,
  name = params$grantee
)
report_data <- targets::tar_read(report_data) |>
  filter_report_data(
    project_ids = grantee$project_ids,
    is_all_grantees = grantee$is_all_grantees
  )
checks <- run_checks(report_data = report_data)
```

If the `report_data` target does not exist, the setup chunk aborts with a `{cli}` message telling the user to run `targets::tar_make()`.

An interactive-development chunk sets a default `params` when `params` does not exist, as today.

### Structure

1. **Overview**
   - Introduction (grantee, programs, period) and population counts from `summarise_population()`.
   - Response rates: `plot_response_rates()`. One horizontal bar per element (`in_summary == TRUE`), response vs. non-response, faceted by entry and exit, sorted lowest rate first, labelled with % and X/N. The explanatory text about denominators stays, updated to mention *Missing data record*.
   - Checks scorecard: `table_checks()`. A `{gt}` table grouped by area, failures first.
2. **Data element analysis**, split into `qmd/_02_universal.qmd`, `qmd/_03_common.qmd`, `qmd/_04_rhy.qmd`. Headings and any custom prose are hand-written. Each element uses:
   - `describe_element(registry, element)`: the standard sentence on collection point and universe, generated from the registry (e.g. "This data element is collected at project start and is required for all adults."). Gated elements name the gate.
   - `plot_element_responses(responses, registry, element)`: a stacked horizontal bar per stage, segmented by `response_status`.
   - `table_element_responses(responses, registry, element)`: counts and % per status for entry and exit, with a total row.
   - Special tables where they apply: `table_ssn_crosstab()`, `table_labor_crosstab()`, `table_services()`.
   - `show_checks(checks, area)` at the end of each area.

### Plots and tables (`R/plots.R`, `R/tables.R`)

- `theme_report()` and the existing `palette` are shared by every chart.
- Colours: *Client provided a response* uses the brand blue; the non-response categories use a yellow → red ramp in a fixed order; *Missing data record* is grey.
- `{gt}` tables share one `style_gt()` helper (Roboto, bold column labels), replacing the repeated `gt::tab_options()` blocks.
- Empty inputs (e.g. no exits in the period) render a short "No exits in this period" note instead of erroring.

### Rendering (`render_reports.R`)

Reads the config with `read_config()` and calls `quarto::quarto_render()` once per grantee (including "All Grantees") with `execute_params = list(grantee = name)`. Output file: `Data Quality Report - <grantee> - <period start> to <period end>.pdf`.

Developing one report:

```r
targets::tar_make()
quarto::quarto_render(
  input = "report.qmd",
  execute_params = list(grantee = "Huck House")
)
```

## File layout

| Path | Contents |
| --- | --- |
| `_targets.R` | Pipeline definition. |
| `_config.yml` | Period and grantee → project mapping. |
| `R/config.R` | `read_config()`, `get_grantee()`, `check_config_coverage()`, `migrate_config_to_ids()` |
| `R/population.R` | `build_population()`, universe helpers |
| `R/registry.R` | `create_element_registry()`, `describe_element()` |
| `R/sources.R` | `build_sources()`, `prep_*()` |
| `R/responses.R` | `build_responses()`, `summarise_response_rates()`, `summarise_population()` |
| `R/check_inputs.R` | `build_check_inputs()`, `flag_any_source()` |
| `R/checks.R` | `new_check()`, `run_checks()`, `check_*()`, `show_checks()` |
| `R/report_data.R` | `bundle_report_data()`, `filter_report_data()` |
| `R/plots.R` | `theme_report()`, `palette`, `plot_response_rates()`, `plot_element_responses()` |
| `R/tables.R` | `style_gt()`, `table_checks()`, `table_element_responses()`, `table_ssn_crosstab()`, `table_labor_crosstab()`, `table_services()` |
| `report.qmd`, `qmd/` | Report and section prose |
| `render_reports.R` | Render loop |
| `tests/testthat/` | One `test-<topic>.R` per `R/<topic>.R`, plus a helper that sources `R/` |
| `air.toml`, `CLAUDE.md` | Formatter root (Air defaults) and project notes |

Removed: `R/00_constants.R`, `R/01_utils.R`, `R/02_process_data.R`, `R/03_summarise_pct_responses.R`, `qmd/_01_02_responses_summary.qmd`, and the copied chunks in `report.qmd`. The `.Rprofile` VS Code hook stays; nothing depends on globals any more.

New dependencies, added to `postCreateCommand` in `.devcontainer/devcontainer.json`: `targets`, `cli`, `glue`, `purrr`, `stringr`, `tibble`, `yaml`, `scales`, `janitor`, `testthat`.

## Error handling

- `read_config()` and `get_grantee()` abort with `{cli}` messages for invalid periods, duplicate project assignments, missing IDs, and unknown grantee names.
- `config_coverage` warns, never fails.
- `build_responses()` aborts if a registry row names a source or column that does not exist, listing the bad rows.
- Plots and tables handle zero-row inputs.

## Testing

`{testthat}` edition 3, run with `testthat::test_dir("tests/testthat")`. A `helper-source.R` sources every file in `R/`. Tests use small fixture tibbles and never touch the database. Coverage:

- `read_config()`: derived "All Grantees", validation errors (snapshot the `{cli}` messages).
- `check_config_coverage()`: each issue type.
- `build_population()`: period boundaries, universe flags.
- `build_responses()`: *Missing data record*, gate filtering, universe filtering, non-response overrides, unknown source/column error.
- `prep_*()`: duplicate handling, disability completion, labor flag.
- Each `check_*()`: one passing and one failing fixture.
- `filter_report_data()`: project filter, orphans only for "All Grantees".

## Acceptance

For one grantee and one period, compare the new report with the current one. Counts must match except for these documented, intentional differences:

- Detail-section denominators now include *Missing data record*, matching the summary's denominators.
- The orphan-record check can now fail.
- New checks: duplicate records, SSN consistency, age range, heads of household younger than 14, race and ethnicity in the summary.
- "All Grantees" covers configured projects only.

## Out of scope

- Using the `funder` table to detect in-scope projects automatically.
- A response-rate threshold flag.
- Rendering through `{targets}` (`tarchetypes::tar_quarto_rep()`).
- Changes to the Typst template.
