#' Name the PDF of one report
#'
#' @param grantee_name (String) Grantee name, as in `_config.yml`, or "All
#'   Grantees".
#' @param period (List) `start` and `end` dates, from [read_config()].
#'
#' @return (String) The output file name.
report_file_name <- function(grantee_name, period) {
  as.character(
    glue::glue(
      "Data Quality Report - {grantee_name} - ",
      "{period$start} to {period$end}.pdf"
    )
  )
}


#' Render the report for one grantee
#'
#' @description Renders `report.qmd` to Typst PDF in `_output/`. The report
#'   only reads the `report_data` target, so run `targets::tar_make()` first.
#'
#' @param grantee_name (String) Grantee name, exactly as in `_config.yml`, or
#'   "All Grantees".
#' @param period (List) `start` and `end` dates, from [read_config()], used
#'   in the file name.
#'
#' @return (NULL) Invisibly; called for the rendered PDF.
render_report <- function(grantee_name, period) {
  quarto::quarto_render(
    input = "report.qmd",
    output_format = "typst",
    output_file = report_file_name(
      grantee_name = grantee_name,
      period = period
    ),
    execute_params = list(grantee = grantee_name)
  )

  invisible(NULL)
}
