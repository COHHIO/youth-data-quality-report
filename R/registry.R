#' Create the data element registry
#'
#' @description The single list of data elements the report analyses. Each
#'   row is one element at one collection stage and says where its responses
#'   live (`source` and `column`, see [build_sources()]; `file` is the HMIS
#'   CSV file the column comes from), which clients it is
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
#'   `label`, `section`, `stage`, `source`, `file`, `column`, `universe`,
#'   `gate_column`, `gate_value`, `in_summary`, and `non_response_values` (a
#'   list of character vectors).
create_element_registry <- function() {
  hoh <- "hoh_and_or_adult"

  # fmt: skip
  registry <- tibble::tribble(
    ~element,                              ~label,                                  ~section,                  ~stage,  ~source,             ~file,                     ~column,                                ~universe,     ~gate_column,                     ~gate_value,
    "ssn",                                 "Social Security Number",                "Universal",               "entry", "enrollment_client", "Client.csv",              "ssn_data_quality",                     "all_clients", NA,                               NA,
    "date_of_birth",                       "Date of Birth",                         "Universal",               "entry", "enrollment_client", "Client.csv",              "age_grouped",                          "all_clients", NA,                               NA,
    "race_and_ethnicity",                  "Race and Ethnicity",                    "Universal",               "entry", "ethnicity",         "Client.csv",              "has_valid_selection",                  "all_clients", NA,                               NA,
    "sex",                                 "Sex",                                   "Universal",               "entry", "enrollment_client", "Client.csv",              "sex",                                  "all_clients", NA,                               NA,
    "veteran_status",                      "Veteran Status",                        "Universal",               "entry", "enrollment_client", "Client.csv",              "veteran_status",                       "adults",      NA,                               NA,
    "relationship_to_ho_h",                "Relationship to Head of Household",     "Universal",               "entry", "enrollment_client", "Enrollment.csv",          "relationship_to_ho_h",                 "all_clients", NA,                               NA,
    "living_situation",                    "Living Situation",                      "Universal",               "entry", "enrollment_client", "Enrollment.csv",          "living_situation",                     hoh,           NA,                               NA,
    "living_situation",                    "Living Situation",                      "Universal",               "exit",  "exit",              "Exit.csv",                "destination",                          "all_clients", NA,                               NA,
    "income_from_any_source",              "Income from Any Source",                "Common program-specific", "entry", "income",            "IncomeBenefits.csv",      "income_from_any_source",               hoh,           NA,                               NA,
    "income_from_any_source",              "Income from Any Source",                "Common program-specific", "exit",  "income",            "IncomeBenefits.csv",      "income_from_any_source",               hoh,           NA,                               NA,
    "benefits_from_any_source",            "Non-Cash Benefits from Any Source",     "Common program-specific", "entry", "benefits",          "IncomeBenefits.csv",      "benefits_from_any_source",             hoh,           NA,                               NA,
    "benefits_from_any_source",            "Non-Cash Benefits from Any Source",     "Common program-specific", "exit",  "benefits",          "IncomeBenefits.csv",      "benefits_from_any_source",             hoh,           NA,                               NA,
    "insurance_from_any_source",           "Health Insurance from Any Source",      "Common program-specific", "entry", "benefits",          "IncomeBenefits.csv",      "insurance_from_any_source",            "all_clients", NA,                               NA,
    "insurance_from_any_source",           "Health Insurance from Any Source",      "Common program-specific", "exit",  "benefits",          "IncomeBenefits.csv",      "insurance_from_any_source",            "all_clients", NA,                               NA,
    "physical_disability",                 "Physical Disability",                   "Common program-specific", "entry", "disabilities",      "Disabilities.csv",        "physical_disability",                  "all_clients", NA,                               NA,
    "physical_disability",                 "Physical Disability",                   "Common program-specific", "exit",  "disabilities",      "Disabilities.csv",        "physical_disability",                  "all_clients", NA,                               NA,
    "developmental_disability",            "Developmental Disability",              "Common program-specific", "entry", "disabilities",      "Disabilities.csv",        "developmental_disability",             "all_clients", NA,                               NA,
    "developmental_disability",            "Developmental Disability",              "Common program-specific", "exit",  "disabilities",      "Disabilities.csv",        "developmental_disability",             "all_clients", NA,                               NA,
    "chronic_health_condition",            "Chronic Health Condition",              "Common program-specific", "entry", "disabilities",      "Disabilities.csv",        "chronic_health_condition",             "all_clients", NA,                               NA,
    "chronic_health_condition",            "Chronic Health Condition",              "Common program-specific", "exit",  "disabilities",      "Disabilities.csv",        "chronic_health_condition",             "all_clients", NA,                               NA,
    "hiv_aids",                            "HIV/AIDS",                              "Common program-specific", "entry", "disabilities",      "Disabilities.csv",        "hiv_aids",                             "all_clients", NA,                               NA,
    "hiv_aids",                            "HIV/AIDS",                              "Common program-specific", "exit",  "disabilities",      "Disabilities.csv",        "hiv_aids",                             "all_clients", NA,                               NA,
    "mental_health_disorder",              "Mental Health Disorder",                "Common program-specific", "entry", "disabilities",      "Disabilities.csv",        "mental_health_disorder",               "all_clients", NA,                               NA,
    "mental_health_disorder",              "Mental Health Disorder",                "Common program-specific", "exit",  "disabilities",      "Disabilities.csv",        "mental_health_disorder",               "all_clients", NA,                               NA,
    "substance_use_disorder",              "Substance Use Disorder",                "Common program-specific", "entry", "disabilities",      "Disabilities.csv",        "substance_use_disorder",               "all_clients", NA,                               NA,
    "substance_use_disorder",              "Substance Use Disorder",                "Common program-specific", "exit",  "disabilities",      "Disabilities.csv",        "substance_use_disorder",               "all_clients", NA,                               NA,
    "domestic_violence_survivor",          "Domestic Violence Survivor",            "Common program-specific", "entry", "domestic_violence", "HealthAndDV.csv",         "domestic_violence_survivor",           hoh,           NA,                               NA,
    "when_occurred",                       "When Occurred",                         "Common program-specific", "entry", "domestic_violence", "HealthAndDV.csv",         "when_occurred",                        hoh,           "domestic_violence_survivor",     "Yes",
    "currently_fleeing",                   "Currently Fleeing",                     "Common program-specific", "entry", "domestic_violence", "HealthAndDV.csv",         "currently_fleeing",                    hoh,           "domestic_violence_survivor",     "Yes",
    "referral_source",                     "Referral Source",                       "RHY",                     "entry", "enrollment_client", "Enrollment.csv",          "referral_source",                      hoh,           NA,                               NA,
    "last_grade_completed",                "Last Grade Completed",                  "RHY",                     "entry", "education",         "EmploymentEducation.csv", "last_grade_completed",                 hoh,           NA,                               NA,
    "last_grade_completed",                "Last Grade Completed",                  "RHY",                     "exit",  "education",         "EmploymentEducation.csv", "last_grade_completed",                 hoh,           NA,                               NA,
    "school_status",                       "School Status",                         "RHY",                     "entry", "education",         "EmploymentEducation.csv", "school_status",                        hoh,           NA,                               NA,
    "school_status",                       "School Status",                         "RHY",                     "exit",  "education",         "EmploymentEducation.csv", "school_status",                        hoh,           NA,                               NA,
    "employed",                            "Employed",                              "RHY",                     "entry", "employment",        "EmploymentEducation.csv", "employed",                             hoh,           NA,                               NA,
    "employed",                            "Employed",                              "RHY",                     "exit",  "employment",        "EmploymentEducation.csv", "employed",                             hoh,           NA,                               NA,
    "employment_type",                     "Employment Type",                       "RHY",                     "entry", "employment",        "EmploymentEducation.csv", "employment_type",                      hoh,           "employed",                       "Yes",
    "employment_type",                     "Employment Type",                       "RHY",                     "exit",  "employment",        "EmploymentEducation.csv", "employment_type",                      hoh,           "employed",                       "Yes",
    "not_employed_reason",                 "Not Employed Reason",                   "RHY",                     "entry", "employment",        "EmploymentEducation.csv", "not_employed_reason",                  hoh,           "employed",                       "No",
    "not_employed_reason",                 "Not Employed Reason",                   "RHY",                     "exit",  "employment",        "EmploymentEducation.csv", "not_employed_reason",                  hoh,           "employed",                       "No",
    "general_health_status",               "General Health Status",                 "RHY",                     "entry", "health",            "HealthAndDV.csv",         "general_health_status",                hoh,           NA,                               NA,
    "general_health_status",               "General Health Status",                 "RHY",                     "exit",  "health",            "HealthAndDV.csv",         "general_health_status",                hoh,           NA,                               NA,
    "dental_health_status",                "Dental Health Status",                  "RHY",                     "entry", "health",            "HealthAndDV.csv",         "dental_health_status",                 hoh,           NA,                               NA,
    "dental_health_status",                "Dental Health Status",                  "RHY",                     "exit",  "health",            "HealthAndDV.csv",         "dental_health_status",                 hoh,           NA,                               NA,
    "mental_health_status",                "Mental Health Status",                  "RHY",                     "entry", "health",            "HealthAndDV.csv",         "mental_health_status",                 hoh,           NA,                               NA,
    "mental_health_status",                "Mental Health Status",                  "RHY",                     "exit",  "health",            "HealthAndDV.csv",         "mental_health_status",                 hoh,           NA,                               NA,
    "pregnancy_status",                    "Pregnancy Status",                      "RHY",                     "entry", "health",            "HealthAndDV.csv",         "pregnancy_status",                     hoh,           NA,                               NA,
    "pregnancy_status",                    "Pregnancy Status",                      "RHY",                     "exit",  "health",            "HealthAndDV.csv",         "pregnancy_status",                     hoh,           NA,                               NA,
    "former_ward_child_welfare",           "Former Ward of Child Welfare",          "RHY",                     "entry", "enrollment_client", "Enrollment.csv",          "former_ward_child_welfare",            hoh,           NA,                               NA,
    "former_ward_juvenile_justice",        "Former Ward of Juvenile Justice",       "RHY",                     "entry", "enrollment_client", "Enrollment.csv",          "former_ward_juvenile_justice",         hoh,           NA,                               NA,
    "exchange_for_sex",                    "Exchange for Sex",                      "RHY",                     "exit",  "exit",              "Exit.csv",                "exchange_for_sex",                     hoh,           NA,                               NA,
    "count_of_exchange_for_sex",           "Count of Exchange for Sex",             "RHY",                     "exit",  "exit",              "Exit.csv",                "count_of_exchange_for_sex",            hoh,           "exchange_for_sex",               "Yes",
    "asked_or_forced_to_exchange_for_sex", "Asked or Forced to Exchange for Sex",   "RHY",                     "exit",  "exit",              "Exit.csv",                "asked_or_forced_to_exchange_for_sex",  hoh,           "exchange_for_sex",               "Yes",
    "work_place_violence_threats",         "Workplace Violence Threats",            "RHY",                     "exit",  "exit",              "Exit.csv",                "work_place_violence_threats",          hoh,           NA,                               NA,
    "workplace_promise_difference",        "Workplace Promise Difference",          "RHY",                     "exit",  "exit",              "Exit.csv",                "workplace_promise_difference",         hoh,           NA,                               NA,
    "coerced_to_continue_work",            "Coerced to Continue Work",              "RHY",                     "exit",  "exit",              "Exit.csv",                "coerced_to_continue_work",             hoh,           "experienced_labor_exploitation", "Yes",
    "project_completion_status",           "Project Completion Status",             "RHY",                     "exit",  "exit",              "Exit.csv",                "project_completion_status",            hoh,           NA,                               NA,
    "counseling_received",                 "Counseling Received",                   "RHY",                     "exit",  "exit",              "Exit.csv",                "counseling_received",                  hoh,           NA,                               NA,
    "destination_safe_client",             "Safe and Appropriate Exit (Client)",    "RHY",                     "exit",  "exit",              "Exit.csv",                "destination_safe_client",              hoh,           NA,                               NA,
    "destination_safe_worker",             "Safe and Appropriate Exit (Worker)",    "RHY",                     "exit",  "exit",              "Exit.csv",                "destination_safe_worker",              hoh,           NA,                               NA
  )

  registry |>
    dplyr::mutate(
      gate_column = as.character(gate_column),
      gate_value = as.character(gate_value),
      in_summary = is.na(gate_column),
      non_response_values = purrr::map2(
        element,
        stage,
        function(element, stage) {
          element_non_response_values(
            element = element,
            stage = stage
          )
        }
      )
    )
}


#' Add the valid values each element can take
#'
#' @description The detail sections show the distribution of the answers
#'   given, with a row for every valid value even when no client chose it,
#'   so readers know for sure there are none. The values come from the
#'   factor levels of each element's source column; a character column has
#'   no levels, so its observed values are used, sorted. An element in
#'   [element_value_order()] lists those values first, in that order, so
#'   every value gets a row even when the column has no levels. The display
#'   order is set later (see [count_element_values()]). Non-response values
#'   are left out; they are listed in `non_response_values`.
#'
#'   Living Situation is recorded as the destination at exit, which has
#'   its own list of values, so the values are kept per stage.
#'
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param sources (List) Output of [build_sources()].
#'
#' @return (Data frame) `registry` with `response_values` (a list of
#'   character vectors, in display order).
add_response_values <- function(registry, sources) {
  registry |>
    dplyr::mutate(
      response_values = purrr::pmap(
        list(element, source, column, non_response_values),
        function(element, source, column, non_response_values) {
          values <- sources[[source]][[column]]
          values <- if (is.factor(values)) {
            levels(values)
          } else {
            sort(unique(as.character(values[!is.na(values)])))
          }
          # Values outside the set order (e.g. a new HMIS label) still get
          # a row, after the ordered ones
          ordered <- element_value_order()[[element]]
          values <- c(ordered, setdiff(values, ordered))
          setdiff(values, non_response_values)
        }
      )
    )
}


#' Every value an element can take at one stage
#'
#' @description The valid values from [add_response_values()], then the
#'   non-response values in the order of [status_colours()], with *Data not
#'   collected* last. When `registry` has no `response_values`, the valid
#'   values given in `responses` are used, sorted.
#'
#' @param registry (Data frame) Output of [create_element_registry()],
#'   ideally passed through [add_response_values()].
#' @param element (String) Element ID.
#' @param stage (String) `"entry"` or `"exit"`.
#' @param responses (Data frame) Output of [build_responses()].
#'
#' @return (Character) The values.
#' @noRd
element_values <- function(registry, element, stage, responses) {
  row <- registry[registry$element == element & registry$stage == stage, ]

  valid <- if ("response_values" %in% names(row)) {
    row$response_values[[1]]
  } else {
    given <- responses$response_value[
      responses$element == element &
        responses$stage == stage &
        responses$is_response
    ]
    sort(unique(given))
  }
  non_responses <- setdiff(
    names(
      status_colours(
        statuses = c(response_label(), row$non_response_values[[1]])
      )
    ),
    response_label()
  )

  c(valid, non_responses)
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
#'   The destination recorded as Living Situation at exit also has *Worker
#'   unable to determine* and *No exit interview completed*, which say where
#'   the client went no more than *Client doesn't know* or *Data not
#'   collected* do (the youth annual reports treat them the same way). They
#'   keep their own labels, and are left out at entry, whose list does not
#'   have them, so the entry table does not gain two empty rows.
#'
#' @param element (String) Element ID from the registry.
#' @param stage (String) `"entry"` or `"exit"`.
#'
#' @return (Character) The values that count as a non-response.
#' @noRd
element_non_response_values <- function(element, stage) {
  if (element == "living_situation" && stage == "exit") {
    return(
      c(
        standard_non_response_values(),
        "Worker unable to determine",
        "No exit interview completed"
      )
    )
  }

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
#'   For a follow-up question, passing `responses` adds how many clients
#'   gave the gate answer, out of those who responded to the gating
#'   question, so the reader can see where the table's N comes from.
#'
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param element (String) Element ID.
#' @param responses (Data frame) Optional output of [build_responses()],
#'   usually filtered to one grantee. Adds the gate counts of a follow-up
#'   question and, for a stage where no client was in the element's
#'   universe, a sentence saying why (see [describe_empty_stages()]).
#'
#' @return (String) One or more sentences.
describe_element <- function(registry, element, responses = NULL) {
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

  stages <- paste(stage_names[rows$stage], collapse = " and ")
  universe <- universe_names[[rows$universe[1]]]

  if (dplyr::n_distinct(rows$universe) > 1) {
    parts <- glue::glue(
      "at {stage_names[rows$stage]} for {universe_names[rows$universe]}"
    )
    sentence <- glue::glue(
      "This data element is collected {paste(parts, collapse = ' and ')}."
    )
  } else if (!is.na(rows$gate_column[1])) {
    gate_label <- gate_column_label(
      registry = registry,
      gate_column = rows$gate_column[1]
    )
    sentence <- glue::glue(
      "This data element is collected at {stages} for {universe} whose ",
      "{gate_label} response is {rows$gate_value[1]}"
    )
    if (!is.null(responses)) {
      gate_answers <- count_gate_answers(
        registry = registry,
        rows = rows,
        responses = responses
      )
      if (gate_answers != "") {
        sentence <- paste0(sentence, ": ", gate_answers)
      }
    }
    sentence <- paste0(sentence, ".")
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

  if (!is.null(responses)) {
    sentence <- paste(
      c(
        sentence,
        describe_empty_stages(
          registry = registry,
          rows = rows,
          responses = responses
        )
      ),
      collapse = " "
    )
  }

  as.character(sentence)
}


#' Explain the stages where no client was asked an element
#'
#' @description A stage with no client in the element's universe would
#'   otherwise read as "0 of the 0 who responded" above an empty table. For
#'   a follow-up question this says why no one was asked: nobody responded
#'   to the gating question, or nobody gave the gate answer. Stages with the
#'   same reason share one sentence.
#'
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param rows (Data frame) The element's registry rows.
#' @param responses (Data frame) Output of [build_responses()].
#'
#' @return (Character) Zero or more sentences.
#' @noRd
describe_empty_stages <- function(registry, rows, responses) {
  stage_names <- c(entry = "project start", exit = "project exit")
  n_asked <- purrr::map_int(
    rows$stage,
    function(stage_value) {
      sum(responses$element == rows$element[1] & responses$stage == stage_value)
    }
  )
  empty <- rows[n_asked == 0, ]

  if (nrow(empty) == 0) {
    return(character())
  }

  if (is.na(rows$gate_column[1])) {
    where <- if (nrow(empty) == nrow(rows)) {
      "in this period"
    } else {
      paste("at", paste(stage_names[empty$stage], collapse = " or "))
    }
    return(as.character(glue::glue("No client {where} was required to answer it.")))
  }

  gate_label <- gate_column_label(
    registry = registry,
    gate_column = rows$gate_column[1]
  )
  gate_element <- registry$element[registry$column == rows$gate_column[1]][1]
  respondent_names <- c(
    all_clients = "client",
    adults = "adult",
    hoh_and_or_adult = "head of household or adult"
  )

  reasons <- purrr::map_chr(
    empty$stage,
    function(stage_value) {
      n_responded <- sum(
        responses$element %in% gate_element &
          responses$stage == stage_value &
          responses$is_response
      )
      if (!is.na(gate_element) && n_responded == 0) {
        glue::glue(
          "No {respondent_names[[rows$universe[1]]]} responded to {gate_label}"
        )
      } else {
        glue::glue("No client answered {rows$gate_value[1]} to {gate_label}")
      }
    }
  )

  purrr::map_chr(
    unique(reasons),
    function(reason) {
      stages <- paste(
        stage_names[empty$stage[reasons == reason]],
        collapse = " or "
      )
      as.character(
        glue::glue("{reason} at {stages}, so no one was asked this question.")
      )
    }
  )
}


#' Caption an element's detail chart or table
#'
#' @description Builds a title-case caption from the registry label and the
#'   stages the element is collected at, so the lists of figures and tables
#'   name each element as its section does.
#'
#' @inheritParams describe_element
#' @param type (String) `"table"` for the response table, `"chart"` for the
#'   bar chart of the share of clients by response.
#' @param stage (String) Optional `"entry"` or `"exit"`, for a chart of one
#'   stage (see [plot_element_responses()]).
#'
#' @return (String) The caption, e.g. "Social Security Number Responses at
#'   Project Start" or "Share of Clients by Sex Response at Project Start".
caption_element <- function(
  registry,
  element,
  type = c("table", "chart"),
  stage = NULL
) {
  type <- rlang::arg_match(type)
  rows <- registry[registry$element == element, ]

  if (nrow(rows) == 0) {
    cli::cli_abort("Unknown element {.val {element}}.")
  }

  stage_names <- c(entry = "Project Start", exit = "Project Exit")
  stages <- paste(
    stage_names[intersect(names(stage_names), stage %||% rows$stage)],
    collapse = " and "
  )
  label <- rows$label[1]

  switch(
    type,
    table = as.character(glue::glue("{label} Responses at {stages}")),
    chart = as.character(
      glue::glue("Share of Clients by {label} Response at {stages}")
    )
  )
}


#' Count the clients who gave a follow-up question's gate answer
#'
#' @description For each stage where anyone was asked, the number of
#'   clients asked the follow-up (its table's N) out of the clients who
#'   responded to the gating question; [describe_empty_stages()] covers the
#'   stages where no one was. A derived gate has no single gating question, so only the
#'   number asked is given. The stage is named only when there are two.
#'
#' @param registry (Data frame) Output of [create_element_registry()].
#' @param rows (Data frame) The follow-up's registry rows.
#' @param responses (Data frame) Output of [build_responses()].
#'
#' @return (String) E.g. "94 of the 332 who responded" or "120 of the 300
#'   who responded at project start and 85 of the 210 who responded at
#'   project exit"; empty when no one was asked at any stage.
#' @noRd
count_gate_answers <- function(registry, rows, responses) {
  stage_names <- c(entry = "project start", exit = "project exit")
  gate_element <- registry$element[registry$column == rows$gate_column[1]][1]

  parts <- purrr::map_chr(
    rows$stage,
    function(stage_value) {
      n_asked <- sum(
        responses$element == rows$element[1] &
          responses$stage == stage_value
      )
      if (n_asked == 0) {
        return(NA_character_)
      }
      if (is.na(gate_element)) {
        noun <- if (n_asked == 1) "client" else "clients"
        part <- glue::glue("{n_asked} {noun}")
      } else {
        n_responded <- sum(
          responses$element == gate_element &
            responses$stage == stage_value &
            responses$is_response
        )
        part <- glue::glue("{n_asked} of the {n_responded} who responded")
      }
      if (nrow(rows) > 1) {
        part <- glue::glue("{part} at {stage_names[[stage_value]]}")
      }
      as.character(part)
    }
  )

  paste(parts[!is.na(parts)], collapse = " and ")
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
