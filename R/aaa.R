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


#' Program-specific data files
#'
#' @description The HMIS files whose records are collected per enrollment
#'   at each collection point, as opposed to `Enrollment.csv`, `Client.csv`,
#'   and `Exit.csv`. A required client with no record in one of them counts
#'   as *Data not collected*, and [check_missing_records()] counts those
#'   clients per file. Listed in the order the report names them.
#'
#' @return (Character) File names, as in the registry's `file` column.
#' @noRd
program_specific_files <- function() {
  c(
    "Disabilities.csv",
    "EmploymentEducation.csv",
    "HealthAndDV.csv",
    "IncomeBenefits.csv"
  )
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
#'   label in `response_status`, which the summary response rates count. The
#'   detail sections show the values themselves, from `response_value` (see
#'   [build_responses()]).
#'
#' @return (String) The response label.
#' @noRd
response_label <- function() {
  "Client provided an answer"
}


#' Label for a valid race and ethnicity response
#'
#' @description Race and ethnicity is a multi-select, so its detail chart
#'   and table cannot list one answer per client. A client who selected at
#'   least one category gets this value instead; the categories themselves
#'   are counted in [count_ethnicity_categories()]. The summary still merges
#'   it into [response_label()].
#'
#' @return (String) The response value.
#' @noRd
ethnicity_response_label <- function() {
  "Client identified with one or more races or ethnicities"
}



#' Elements whose valid values have a natural order
#'
#' @description The detail charts and tables list an element's answers
#'   most common first, except for these scales, which keep their own order
#'   (youngest to oldest, best to worst, highest education first) so the
#'   distribution reads along the scale. The factor levels from `{ryha}` do
#'   not follow the HMIS Data Standards order, so they cannot be used for
#'   the other elements; the education elements take their order from
#'   [element_value_order()] instead.
#'
#' @return (Character) Element IDs.
#' @noRd
ordinal_elements <- function() {
  c(
    "date_of_birth",
    "general_health_status",
    "dental_health_status",
    "mental_health_status",
    "last_grade_completed",
    "school_status"
  )
}


#' Valid values of the elements whose `{ryha}` order is wrong
#'
#' @description `{ryha}` gives School Status in reverse order and Last
#'   Grade Completed as a character column with no levels (so sorted
#'   alphabetically, and only the values observed). These orders follow the
#'   youth annual reports (`process_education_data()` in
#'   COHHIO/youth-annual-reports): highest education first, and school
#'   status from completed school to dropped out. *School program does not
#'   have grade levels* is a valid answer but not a grade, so it comes last.
#'   [add_response_values()] lists these values first, so each gets a row
#'   even when no client chose it.
#'
#' @return (List) Character vectors of valid values, named by element ID.
#' @noRd
element_value_order <- function() {
  list(
    last_grade_completed = c(
      "Vocational Degree",
      "Graduate Degree",
      "Bachelor's Degree",
      "Associate's Degree",
      "Some College",
      "GED",
      "Grade 12 / High school diploma",
      "Grades 9-11",
      "Grades 7-8",
      "Grades 5-6",
      "Less than Grade 5",
      "School program does not have grade levels"
    ),
    school_status = c(
      "Obtained GED",
      "Graduated from high school",
      "Attending school regularly",
      "Attending school irregularly",
      "Suspended",
      "Expelled",
      "Dropped out"
    )
  )
}


#' Most valid values an element can list at zero
#'
#' @description An element with more valid values than this (Living
#'   Situation, about 25 at each stage) leaves the values nobody gave out of
#'   its charts and table, which would otherwise be mostly zeros. Every
#'   other element lists all its values, zeros included, so readers know
#'   for sure there are none. Non-responses are always listed.
#'
#' @return (Integer) The number of valid values.
#' @noRd
max_values_with_zeros <- function() {
  12L
}


#' The SSN length each SSN Data Quality value expects
#'
#' @description A *Full SSN reported* needs nine digits, an *Approximate or
#'   partial SSN reported* one to eight, and a non-response none. Any other
#'   pairing of the two SSN fields is a mismatch.
#'
#' @return (Named character) The expected `ssn_length`, named by
#'   `ssn_data_quality`, in the order the report lists the values.
#' @noRd
ssn_expected_length <- function() {
  c(
    "Full SSN reported" = "9 Digits",
    "Approximate or partial SSN reported" = "1 to 8 Digits",
    purrr::set_names(
      rep("No Digits", length(standard_non_response_values())),
      standard_non_response_values()
    )
  )
}


#' Destinations in the HMIS homeless category
#'
#' @description The destinations the HMIS Data Standards group as homeless
#'   situations. An exit to one of them cannot be a safe and appropriate
#'   exit (see [check_safe_exit_destination()]). The labels are the
#'   `{ryha}` levels of `destination`.
#'
#' @return (Character) The destinations.
#' @noRd
homeless_destinations <- function() {
  c(
    "Place not meant for habitation (e.g., a vehicle, an abandoned building, bus/train/subway station/airport or anywhere outside)",
    "Emergency shelter, including hotel or motel paid for with emergency shelter voucher, Host Home shelter",
    "Safe Haven"
  )
}


#' Health Status data elements
#'
#' @description The elements of the Health Status group, which share
#'   `HealthAndDV.csv` with Domestic Violence, in the order of their detail
#'   sections. Passed as `elements` to the group overview functions (e.g.
#'   [plot_file_response_rates()]) so the overview leaves Domestic Violence
#'   out.
#'
#' @return (Character) Element IDs.
#' @noRd
health_status_elements <- function() {
  c(
    "general_health_status",
    "dental_health_status",
    "mental_health_status",
    "pregnancy_status"
  )
}
