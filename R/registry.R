#' Create the data element registry
#'
#' @description The single list of data elements the report analyses. Each
#'   row is one element at one collection stage and says where its responses
#'   live (`source` and `column`, see [build_sources()]), which clients it is
#'   required for (`universe`, see [filter_universe()]), whether it is a
#'   follow-up question asked only after a given answer (`gate_column` and
#'   `gate_value`), and which values count as a non-response.
#'
#'   The registry drives both the summary response rates and the detail
#'   sections, so adding or changing an element is a one-row edit here. The
#'   rows reproduce the elements and universes of the report before the
#'   `{targets}` refactor, following the HMIS Data Standards Manual.
#'
#'   Gated follow-ups are left out of the summary (`in_summary` is `FALSE`),
#'   because their universe depends on another response.
#'
#' @return (Data frame) One row per element and stage with `element`,
#'   `label`, `section`, `stage`, `source`, `column`, `universe`,
#'   `gate_column`, `gate_value`, `in_summary`, and `non_response_values` (a
#'   list of character vectors).
create_element_registry <- function() {
  hoh <- "hoh_and_or_adult"

  # fmt: skip
  registry <- tibble::tribble(
    ~element,                              ~label,                                  ~section,                  ~stage,  ~source,             ~column,                                ~universe,     ~gate_column,                     ~gate_value,
    "ssn",                                 "Social Security Number",                "Universal",               "entry", "enrollment_client", "ssn_data_quality",                     "all_clients", NA,                               NA,
    "date_of_birth",                       "Date of Birth",                         "Universal",               "entry", "enrollment_client", "age_grouped",                          "all_clients", NA,                               NA,
    "race_and_ethnicity",                  "Race and Ethnicity",                    "Universal",               "entry", "ethnicity",         "has_valid_selection",                  "all_clients", NA,                               NA,
    "veteran_status",                      "Veteran Status",                        "Universal",               "entry", "enrollment_client", "veteran_status",                       "adults",      NA,                               NA,
    "relationship_to_ho_h",                "Relationship to Head of Household",     "Universal",               "entry", "enrollment_client", "relationship_to_ho_h",                 "all_clients", NA,                               NA,
    "living_situation",                    "Living Situation",                      "Universal",               "entry", "enrollment_client", "living_situation",                     hoh,           NA,                               NA,
    "living_situation",                    "Living Situation",                      "Universal",               "exit",  "exit",              "destination",                          "all_clients", NA,                               NA,
    "income_from_any_source",              "Income from Any Source",                "Common program-specific", "entry", "income",            "income_from_any_source",               hoh,           NA,                               NA,
    "income_from_any_source",              "Income from Any Source",                "Common program-specific", "exit",  "income",            "income_from_any_source",               hoh,           NA,                               NA,
    "benefits_from_any_source",            "Non-Cash Benefits from Any Source",     "Common program-specific", "entry", "benefits",          "benefits_from_any_source",             hoh,           NA,                               NA,
    "benefits_from_any_source",            "Non-Cash Benefits from Any Source",     "Common program-specific", "exit",  "benefits",          "benefits_from_any_source",             hoh,           NA,                               NA,
    "insurance_from_any_source",           "Health Insurance from Any Source",      "Common program-specific", "entry", "benefits",          "insurance_from_any_source",            "all_clients", NA,                               NA,
    "insurance_from_any_source",           "Health Insurance from Any Source",      "Common program-specific", "exit",  "benefits",          "insurance_from_any_source",            "all_clients", NA,                               NA,
    "physical_disability",                 "Physical Disability",                   "Common program-specific", "entry", "disabilities",      "physical_disability",                  "all_clients", NA,                               NA,
    "physical_disability",                 "Physical Disability",                   "Common program-specific", "exit",  "disabilities",      "physical_disability",                  "all_clients", NA,                               NA,
    "developmental_disability",            "Developmental Disability",              "Common program-specific", "entry", "disabilities",      "developmental_disability",             "all_clients", NA,                               NA,
    "developmental_disability",            "Developmental Disability",              "Common program-specific", "exit",  "disabilities",      "developmental_disability",             "all_clients", NA,                               NA,
    "chronic_health_condition",            "Chronic Health Condition",              "Common program-specific", "entry", "disabilities",      "chronic_health_condition",             "all_clients", NA,                               NA,
    "chronic_health_condition",            "Chronic Health Condition",              "Common program-specific", "exit",  "disabilities",      "chronic_health_condition",             "all_clients", NA,                               NA,
    "hiv_aids",                            "HIV/AIDS",                              "Common program-specific", "entry", "disabilities",      "hiv_aids",                             "all_clients", NA,                               NA,
    "hiv_aids",                            "HIV/AIDS",                              "Common program-specific", "exit",  "disabilities",      "hiv_aids",                             "all_clients", NA,                               NA,
    "mental_health_disorder",              "Mental Health Disorder",                "Common program-specific", "entry", "disabilities",      "mental_health_disorder",               "all_clients", NA,                               NA,
    "mental_health_disorder",              "Mental Health Disorder",                "Common program-specific", "exit",  "disabilities",      "mental_health_disorder",               "all_clients", NA,                               NA,
    "substance_use_disorder",              "Substance Use Disorder",                "Common program-specific", "entry", "disabilities",      "substance_use_disorder",               "all_clients", NA,                               NA,
    "substance_use_disorder",              "Substance Use Disorder",                "Common program-specific", "exit",  "disabilities",      "substance_use_disorder",               "all_clients", NA,                               NA,
    "domestic_violence_survivor",          "Domestic Violence Survivor",            "Common program-specific", "entry", "domestic_violence", "domestic_violence_survivor",           hoh,           NA,                               NA,
    "when_occurred",                       "When Occurred",                         "Common program-specific", "entry", "domestic_violence", "when_occurred",                        hoh,           "domestic_violence_survivor",     "Yes",
    "currently_fleeing",                   "Currently Fleeing",                     "Common program-specific", "entry", "domestic_violence", "currently_fleeing",                    hoh,           "domestic_violence_survivor",     "Yes",
    "referral_source",                     "Referral Source",                       "RHY",                     "entry", "enrollment_client", "referral_source",                      hoh,           NA,                               NA,
    "last_grade_completed",                "Last Grade Completed",                  "RHY",                     "entry", "education",         "last_grade_completed",                 hoh,           NA,                               NA,
    "last_grade_completed",                "Last Grade Completed",                  "RHY",                     "exit",  "education",         "last_grade_completed",                 hoh,           NA,                               NA,
    "school_status",                       "School Status",                         "RHY",                     "entry", "education",         "school_status",                        hoh,           NA,                               NA,
    "school_status",                       "School Status",                         "RHY",                     "exit",  "education",         "school_status",                        hoh,           NA,                               NA,
    "employed",                            "Employed",                              "RHY",                     "entry", "employment",        "employed",                             hoh,           NA,                               NA,
    "employed",                            "Employed",                              "RHY",                     "exit",  "employment",        "employed",                             hoh,           NA,                               NA,
    "employment_type",                     "Employment Type",                       "RHY",                     "entry", "employment",        "employment_type",                      hoh,           "employed",                       "Yes",
    "employment_type",                     "Employment Type",                       "RHY",                     "exit",  "employment",        "employment_type",                      hoh,           "employed",                       "Yes",
    "not_employed_reason",                 "Not Employed Reason",                   "RHY",                     "entry", "employment",        "not_employed_reason",                  hoh,           "employed",                       "No",
    "not_employed_reason",                 "Not Employed Reason",                   "RHY",                     "exit",  "employment",        "not_employed_reason",                  hoh,           "employed",                       "No",
    "general_health_status",               "General Health Status",                 "RHY",                     "entry", "health",            "general_health_status",                hoh,           NA,                               NA,
    "general_health_status",               "General Health Status",                 "RHY",                     "exit",  "health",            "general_health_status",                hoh,           NA,                               NA,
    "dental_health_status",                "Dental Health Status",                  "RHY",                     "entry", "health",            "dental_health_status",                 hoh,           NA,                               NA,
    "dental_health_status",                "Dental Health Status",                  "RHY",                     "exit",  "health",            "dental_health_status",                 hoh,           NA,                               NA,
    "mental_health_status",                "Mental Health Status",                  "RHY",                     "entry", "health",            "mental_health_status",                 hoh,           NA,                               NA,
    "mental_health_status",                "Mental Health Status",                  "RHY",                     "exit",  "health",            "mental_health_status",                 hoh,           NA,                               NA,
    "pregnancy_status",                    "Pregnancy Status",                      "RHY",                     "entry", "health",            "pregnancy_status",                     hoh,           NA,                               NA,
    "pregnancy_status",                    "Pregnancy Status",                      "RHY",                     "exit",  "health",            "pregnancy_status",                     hoh,           NA,                               NA,
    "former_ward_child_welfare",           "Former Ward of Child Welfare",          "RHY",                     "entry", "enrollment_client", "former_ward_child_welfare",            hoh,           NA,                               NA,
    "former_ward_juvenile_justice",        "Former Ward of Juvenile Justice",       "RHY",                     "entry", "enrollment_client", "former_ward_juvenile_justice",         hoh,           NA,                               NA,
    "exchange_for_sex",                    "Exchange for Sex",                      "RHY",                     "exit",  "exit",              "exchange_for_sex",                     hoh,           NA,                               NA,
    "count_of_exchange_for_sex",           "Count of Exchange for Sex",             "RHY",                     "exit",  "exit",              "count_of_exchange_for_sex",            hoh,           "exchange_for_sex",               "Yes",
    "asked_or_forced_to_exchange_for_sex", "Asked or Forced to Exchange for Sex",   "RHY",                     "exit",  "exit",              "asked_or_forced_to_exchange_for_sex",  hoh,           "exchange_for_sex",               "Yes",
    "work_place_violence_threats",         "Workplace Violence Threats",            "RHY",                     "exit",  "exit",              "work_place_violence_threats",          hoh,           NA,                               NA,
    "workplace_promise_difference",        "Workplace Promise Difference",          "RHY",                     "exit",  "exit",              "workplace_promise_difference",         hoh,           NA,                               NA,
    "coerced_to_continue_work",            "Coerced to Continue Work",              "RHY",                     "exit",  "exit",              "coerced_to_continue_work",             hoh,           "experienced_labor_exploitation", "Yes",
    "project_completion_status",           "Project Completion Status",             "RHY",                     "exit",  "exit",              "project_completion_status",            hoh,           NA,                               NA,
    "counseling_received",                 "Counseling Received",                   "RHY",                     "exit",  "exit",              "counseling_received",                  hoh,           NA,                               NA,
    "destination_safe_client",             "Safe and Appropriate Exit (Client)",    "RHY",                     "exit",  "exit",              "destination_safe_client",              hoh,           NA,                               NA,
    "destination_safe_worker",             "Safe and Appropriate Exit (Worker)",    "RHY",                     "exit",  "exit",              "destination_safe_worker",              hoh,           NA,                               NA
  )

  registry |>
    dplyr::mutate(
      gate_column = as.character(gate_column),
      gate_value = as.character(gate_value),
      in_summary = is.na(gate_column),
      non_response_values = purrr::map(element, element_non_response_values)
    )
}


#' Non-response values of one element
#'
#' @description Most elements use [standard_non_response_values()]. The
#'   exceptions follow the HMIS response categories of each element: a
#'   partial SSN does not identify the client, so it counts as a
#'   non-response; date of birth, relationship to head of household, and the
#'   employment follow-ups only have *Data not collected*; and the worker's
#'   assessment of a safe exit uses *Worker does not know*.
#'
#' @param element (String) Element ID from the registry.
#'
#' @return (Character) The values that count as a non-response.
#' @noRd
element_non_response_values <- function(element) {
  switch(
    element,
    ssn = c(
      "Approximate or partial SSN reported",
      standard_non_response_values()
    ),
    date_of_birth = "Data not collected",
    race_and_ethnicity = "Data not collected",
    relationship_to_ho_h = "Data not collected",
    employment_type = "Data not collected",
    not_employed_reason = "Data not collected",
    destination_safe_worker = c("Worker does not know", "Data not collected"),
    standard_non_response_values()
  )
}


#' Describe when an element is collected and for whom
#'
#' @description Builds the standard sentence that opens each element's
#'   detail section from the registry, so the sentence cannot drift from the
#'   universe and gate the numbers are computed with.
#'
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param element (String) Element ID.
#'
#' @return (String) One sentence.
describe_element <- function(registry, element) {
  rows <- registry[registry$element == element, ]

  if (nrow(rows) == 0) {
    cli::cli_abort("Unknown element {.val {element}}.")
  }

  stage_names <- c(entry = "project start", exit = "project exit")
  universe_names <- c(
    all_clients = "all clients",
    adults = "adults",
    hoh_and_or_adult = "heads of household and/or adults"
  )

  if (dplyr::n_distinct(rows$universe) > 1) {
    parts <- glue::glue(
      "at {stage_names[rows$stage]} for {universe_names[rows$universe]}"
    )
    return(
      glue::glue(
        "This data element is collected {paste(parts, collapse = ' and ')}."
      ) |>
        as.character()
    )
  }

  stages <- paste(stage_names[rows$stage], collapse = " and ")
  universe <- universe_names[[rows$universe[1]]]

  if (!is.na(rows$gate_column[1])) {
    gate_label <- gate_column_label(
      registry = registry,
      gate_column = rows$gate_column[1]
    )
    sentence <- glue::glue(
      "This data element is collected at {stages} for {universe} whose ",
      "{gate_label} response is {rows$gate_value[1]}."
    )
  } else {
    universe_scope <- if (rows$universe[1] == "all_clients") {
      universe
    } else {
      paste(universe, "only")
    }
    sentence <- glue::glue(
      "This data element is collected at {stages} and is required for ",
      "{universe_scope}."
    )
  }

  as.character(sentence)
}


#' Label of a gate column
#'
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param gate_column (String) A `gate_column` value.
#'
#' @return (String) The label of the gating element, or a fixed label for a
#'   derived gate.
#' @noRd
gate_column_label <- function(registry, gate_column) {
  if (gate_column == "experienced_labor_exploitation") {
    return("Workplace Violence Threats or Workplace Promise Difference")
  }

  registry$label[registry$column == gate_column][1]
}
