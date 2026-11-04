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
  expect_equal(living_exit$column, "destination")
  expect_equal(living_exit$universe, "all_clients")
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
