# Render one Data Quality Report per grantee in `_config.yml`, plus "All
# Grantees", for the period in `_config.yml`.
#
# Run `targets::tar_make()` first; rendering only reads the `report_data`
# target. To render a single report while developing:
#
#   quarto::quarto_render(
#     input = "report.qmd",
#     execute_params = list(grantee = "Huck House")
#   )

source("R/config.R")

config <- read_config(file = "_config.yml")

purrr::walk(
  grantees_to_render(config = config),
  function(grantee) {
    output_file <- glue::glue(
      "Data Quality Report - {grantee$name} - ",
      "{config$period$start} to {config$period$end}.pdf"
    )

    quarto::quarto_render(
      input = "report.qmd",
      output_format = "typst",
      output_file = output_file,
      execute_params = list(grantee = grantee$name)
    )
  }
)
