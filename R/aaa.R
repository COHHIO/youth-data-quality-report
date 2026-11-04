#' Columns that identify a client enrollment
#'
#' @description Every HMIS data element record is keyed by these three
#'   columns. Joins between the population and the data element sources use
#'   all three, because `enrollment_id` and `personal_id` are only unique
#'   within an `organization_id`.
#'
#' @return (Character) The three ID column names.
#' @noRd
id_columns <- function() {
  c("enrollment_id", "personal_id", "organization_id")
}


#' Standard HMIS non-response values
#'
#' @description The three values that the HMIS Data Standards use to record
#'   that a client did not give a response. Elements with different
#'   non-response values override these in [create_element_registry()].
#'
#' @return (Character) The three non-response values.
#' @noRd
standard_non_response_values <- function() {
  c(
    "Client doesn't know",
    "Client prefers not to answer",
    "Data not collected"
  )
}


#' Label for a valid response
#'
#' @description All valid values of a data element are merged into this one
#'   label, because the report evaluates response completeness rather than
#'   the distribution of valid values.
#'
#' @return (String) The response label.
#' @noRd
response_label <- function() {
  "Client provided a response"
}


#' Label for an enrollment with no data record
#'
#' @description Used when an enrollment or exit in the period has no record
#'   in the source file of a data element, so that missing records count as
#'   non-responses with the same denominator as the summary.
#'
#' @return (String) The missing record label.
#' @noRd
missing_record_label <- function() {
  "Missing data record"
}
