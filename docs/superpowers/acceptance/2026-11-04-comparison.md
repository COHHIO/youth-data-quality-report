# Acceptance Comparison: `{targets}` Refactor

Date: 2026-11-04

## Method

The old pipeline (`main`, `R/00_constants.R` to `R/03_summarise_pct_responses.R`) and the new pipeline (`refactor/targets-pipeline`) were run on the same `dm` snapshot (`data/dm_20261104.rds`, pulled from prod on 2026-11-04) for the period 2026-07-01 to 2026-09-30. The old scripts were sourced with the snapshot in place of `ryha::create_dm("prod")`; nothing else was changed.

Two grantees whose programs all resolved to project IDs were compared: Zepf Center (2 projects) and Summit County Health District (6 projects).

## Summary response rates

For both grantees, all 49 element and stage rows of the old summary (`summarise_pct_responses()`) match the new `summarise_response_rates()` exactly, in both the response count and the denominator.

The only extra row is Race and Ethnicity at entry, which is new in the summary (intentional).

## Detail breakdowns

The old detail tables counted only the records that exist. After removing the new *Missing data record* category, the new status counts match the old tables exactly for every element spot-checked, in both grantees:

| Element | Stage | Zepf Center | Summit County |
| --- | --- | --- | --- |
| Income from Any Source | entry | match | match |
| Physical Disability | exit | match | match |
| Safe and Appropriate Exit (Worker) | exit | match | match |
| When Occurred (gated) | entry | match (no survivors) | match |

## Intentional differences

These differences from the old report are by design (see the spec's *Acceptance* section):

- Detail tables now include *Missing data record*, so their totals equal the summary denominators.
- "All Grantees" covers configured projects only. With the current `_config.yml` that is 430 entries, against 473 in the period across all projects; the 7 unmapped projects are listed by `targets::tar_read(config_coverage)`.
- The orphan-record check can now fail (it could not before).
- New checks: duplicate records, SSN quality against SSN length, age range, heads of household younger than 14, and race and ethnicity in the summary.
- A record whose value is `NA` counts as *Data not collected* (the old code counted it as a response). No element in the two compared grantees was affected.
- The age histogram and the heads-of-household-by-age chart were removed.
- Age at entry now counts the birthday itself (the old calculation divided by 365.25 days and was one year short on the birthday). In this period, 2 entries move from under 18 to 18, which can change adult and heads of household and/or adults denominators by up to 2. The comparison above was run before this fix.
- Duplicate enrollment IDs and household heads are now compared within an organization, as HMIS IDs are only unique within one.

## Open item

10 program names in the old `_config.yml` did not match any project name in the data and are not yet in the new config. The `config_coverage` target lists the 7 active projects that are unmapped, with a probable grantee where one can be inferred. These need to be assigned before rendering the affected grantees: Huck House, Lighthouse Youth Services (one program), Marion Goodwill Industries, Sojourners Care Network, The Trumbull County Health Department, and A Place for Me.
