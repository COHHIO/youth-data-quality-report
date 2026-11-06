test_that("registry has one row per element and stage", {
  registry <- create_element_registry()

  expect_false(anyDuplicated(registry[c("element", "stage")]) > 0)
  expect_true(all(registry$stage %in% c("entry", "exit")))
  expect_true(
    all(registry$universe %in% c("all_clients", "adults", "hoh_and_or_adult"))
  )
  expect_true(
    all(registry$section %in% c("Universal", "Common program-specific", "RHY"))
  )
})

test_that("registry encodes the exceptions", {
  registry <- create_element_registry()
  non_response <- function(element_id) {
    registry$non_response_values[[which(registry$element == element_id)[1]]]
  }
  living_exit <- dplyr::filter(
    registry,
    element == "living_situation",
    stage == "exit"
  )

  expect_true("Approximate or partial SSN reported" %in% non_response("ssn"))
  expect_equal(
    non_response("destination_safe_worker"),
    c("Worker does not know", "Data not collected")
  )
  expect_equal(non_response("relationship_to_ho_h"), "Data not collected")
  expect_equal(non_response("veteran_status"), standard_non_response_values())
  expect_equal(non_response("sex"), standard_non_response_values())
  expect_equal(living_exit$column, "destination")
  expect_equal(living_exit$universe, "all_clients")
  expect_equal(
    living_exit$non_response_values[[1]],
    c(
      standard_non_response_values(),
      "Worker unable to determine",
      "No exit interview completed"
    )
  )
  living_entry <- dplyr::filter(
    registry,
    element == "living_situation",
    stage == "entry"
  )
  expect_equal(
    living_entry$non_response_values[[1]],
    standard_non_response_values()
  )
})

test_that("gated elements are out of the summary", {
  registry <- create_element_registry()
  gated <- dplyr::filter(registry, !is.na(gate_column))

  expect_true(nrow(gated) > 0)
  expect_false(any(gated$in_summary))
})

test_that("describe_element writes the sentence", {
  registry <- create_element_registry()

  expect_equal(
    describe_element(
      registry = registry,
      element = "veteran_status"
    ),
    "This data element is collected at project start and is required for adults only."
  )
  expect_equal(
    describe_element(
      registry = registry,
      element = "living_situation"
    ),
    "This data element is collected at project start for heads of household and/or adults and at project exit for all clients."
  )
  expect_equal(
    describe_element(
      registry = registry,
      element = "when_occurred"
    ),
    "This data element is collected at project start for heads of household and/or adults whose Domestic Violence Survivor response is Yes."
  )
  expect_equal(
    describe_element(
      registry = registry,
      element = "employed"
    ),
    "This data element is collected at project start and project exit and is required for heads of household and/or adults only."
  )
})

test_that("describe_element counts the gate answers of a follow-up", {
  registry <- create_element_registry()
  responses <- tibble::tribble(
    ~element,                     ~stage,  ~is_response,
    "domestic_violence_survivor", "entry", TRUE,
    "domestic_violence_survivor", "entry", TRUE,
    "domestic_violence_survivor", "entry", TRUE,
    "domestic_violence_survivor", "entry", FALSE,
    "when_occurred",              "entry", TRUE,
    "when_occurred",              "entry", FALSE,
    "employed",                   "entry", TRUE,
    "employed",                   "entry", TRUE,
    "employed",                   "exit",  TRUE,
    "employment_type",            "entry", TRUE,
    "coerced_to_continue_work",   "exit",  TRUE
  )

  expect_equal(
    describe_element(
      registry = registry,
      element = "when_occurred",
      responses = responses
    ),
    "This data element is collected at project start for heads of household and/or adults whose Domestic Violence Survivor response is Yes: 2 of the 3 who responded."
  )
  expect_equal(
    describe_element(
      registry = registry,
      element = "employment_type",
      responses = responses
    ),
    "This data element is collected at project start and project exit for heads of household and/or adults whose Employed response is Yes: 1 of the 2 who responded at project start. No client answered Yes to Employed at project exit, so no one was asked this question."
  )
  expect_equal(
    describe_element(
      registry = registry,
      element = "coerced_to_continue_work",
      responses = responses
    ),
    "This data element is collected at project exit for heads of household and/or adults whose Workplace Violence Threats or Workplace Promise Difference response is Yes: 1 client."
  )
  expect_equal(
    describe_element(
      registry = registry,
      element = "veteran_status",
      responses = responses
    ),
    "This data element is collected at project start and is required for adults only. No client in this period was required to answer it."
  )
})

test_that("registry lists sex as a universal element for all clients", {
  sex <- dplyr::filter(create_element_registry(), element == "sex")

  expect_equal(sex$stage, "entry")
  expect_equal(sex$source, "enrollment_client")
  expect_equal(sex$file, "Client.csv")
  expect_equal(sex$universe, "all_clients")
  expect_true(sex$in_summary)
})

test_that("describe_element explains a follow-up nobody was asked", {
  registry <- create_element_registry()
  no_gate_response <- tibble::tribble(
    ~element,                     ~stage,  ~is_response,
    "domestic_violence_survivor", "entry", FALSE,
    "domestic_violence_survivor", "entry", FALSE
  )
  gate_answered_no <- tibble::tribble(
    ~element,                     ~stage,  ~is_response,
    "domestic_violence_survivor", "entry", TRUE,
    "employed",                   "entry", TRUE,
    "employment_type",            "entry", TRUE,
    "employed",                   "exit",  TRUE
  )

  expect_equal(
    describe_element(
      registry = registry,
      element = "when_occurred",
      responses = no_gate_response
    ),
    "This data element is collected at project start for heads of household and/or adults whose Domestic Violence Survivor response is Yes. No head of household or adult responded to Domestic Violence Survivor at project start, so no one was asked this question."
  )
  expect_equal(
    describe_element(
      registry = registry,
      element = "when_occurred",
      responses = gate_answered_no
    ),
    "This data element is collected at project start for heads of household and/or adults whose Domestic Violence Survivor response is Yes. No client answered Yes to Domestic Violence Survivor at project start, so no one was asked this question."
  )
  expect_equal(
    describe_element(
      registry = registry,
      element = "employment_type",
      responses = gate_answered_no
    ),
    "This data element is collected at project start and project exit for heads of household and/or adults whose Employed response is Yes: 1 of the 1 who responded at project start. No client answered Yes to Employed at project exit, so no one was asked this question."
  )
  expect_equal(
    describe_element(
      registry = registry,
      element = "coerced_to_continue_work",
      responses = gate_answered_no
    ),
    "This data element is collected at project exit for heads of household and/or adults whose Workplace Violence Threats or Workplace Promise Difference response is Yes. No client answered Yes to Workplace Violence Threats or Workplace Promise Difference at project exit, so no one was asked this question."
  )
})

test_that("describe_element explains an element nobody was required to answer", {
  registry <- create_element_registry()
  responses <- tibble::tribble(
    ~element,  ~stage,  ~is_response,
    "employed", "entry", TRUE
  )

  expect_equal(
    describe_element(
      registry = registry,
      element = "veteran_status",
      responses = responses
    ),
    "This data element is collected at project start and is required for adults only. No client in this period was required to answer it."
  )
  expect_equal(
    describe_element(
      registry = registry,
      element = "employed",
      responses = responses
    ),
    "This data element is collected at project start and project exit and is required for heads of household and/or adults only. No client at project exit was required to answer it."
  )
})

test_that("caption_element names the element and its stages", {
  registry <- create_element_registry()

  expect_equal(
    caption_element(
      registry = registry,
      element = "living_situation"
    ),
    "Living Situation Responses at Project Start and Project Exit"
  )
  expect_equal(
    caption_element(
      registry = registry,
      element = "ssn"
    ),
    "Social Security Number Responses at Project Start"
  )
  expect_equal(
    caption_element(
      registry = registry,
      element = "sex",
      type = "chart"
    ),
    "Share of Clients by Sex Response at Project Start"
  )
  expect_error(
    caption_element(
      registry = registry,
      element = "unknown"
    ),
    "Unknown element"
  )
})

test_that("add_response_values lists factor levels without non-responses", {
  registry <- create_element_registry()
  sources <- list(
    enrollment_client = tibble::tibble(
      sex = factor(
        "Woman",
        levels = c("Woman", "Man", "Client doesn't know", "Data not collected")
      ),
      ssn_data_quality = "Full SSN reported",
      age_grouped = factor("6-13", levels = c("0-5", "6-13", "Data not collected"))
    )
  )
  rows <- dplyr::filter(
    registry,
    element %in% c("sex", "ssn", "date_of_birth")
  )
  values <- add_response_values(
    registry = rows,
    sources = sources
  )

  expect_equal(values$response_values[[which(values$element == "sex")]], c("Woman", "Man"))
  expect_equal(values$response_values[[which(values$element == "ssn")]], "Full SSN reported")
  expect_equal(values$response_values[[which(values$element == "date_of_birth")]], c("0-5", "6-13"))
})

test_that("add_response_values orders the education values as the annual reports do", {
  registry <- create_element_registry()
  sources <- list(
    education = tibble::tibble(
      # Character, as {ryha} gives it, with a value outside the set order
      last_grade_completed = c("Grades 9-11", "GED", "New grade", "Data not collected"),
      # Reversed levels, as {ryha} gives them
      school_status = factor(
        "Dropped out",
        levels = rev(c(element_value_order()$school_status, "Data not collected"))
      )
    )
  )
  rows <- dplyr::filter(
    registry,
    element %in% c("last_grade_completed", "school_status")
  )
  values <- add_response_values(
    registry = rows,
    sources = sources
  )

  grade <- values$response_values[[which(values$element == "last_grade_completed")[1]]]
  expect_equal(grade, c(element_value_order()$last_grade_completed, "New grade"))
  expect_equal(grade[1], "Vocational Degree")

  status <- values$response_values[[which(values$element == "school_status")[1]]]
  expect_equal(status, element_value_order()$school_status)
  expect_true(all(c("last_grade_completed", "school_status") %in% ordinal_elements()))
})
