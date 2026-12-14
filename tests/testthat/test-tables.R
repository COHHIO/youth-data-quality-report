fixture_table_inputs <- function() {
  dm <- make_fixture_dm()
  population <- build_population(
    dm = dm,
    period = make_fixture_period()
  )
  sources <- build_sources(
    dm = dm,
    population = population
  )
  registry <- create_element_registry() |>
    add_response_values(sources = sources)
  check_inputs <- build_check_inputs(
    dm = dm,
    population = population,
    sources = sources,
    registry = registry,
    period = make_fixture_period()
  )
  list(
    registry = registry,
    responses = build_responses(
      registry = registry,
      sources = sources,
      population = population
    ),
    check_inputs = check_inputs
  )
}

table_data <- function(gt_table) {
  gt_table[["_data"]]
}

test_that("table_labor_crosstab counts", {
  rows <- table_data(
    table_labor_crosstab(check_inputs = fixture_table_inputs()$check_inputs)
  )

  expect_equal(rows$Yes[rows$work_place_violence_threats == "No"], 1)
})

test_that("table_services summarises", {
  rows <- table_data(
    table_services(check_inputs = fixture_table_inputs()$check_inputs)
  )

  expect_equal(rows$n_without_service, c(1, 1))
  expect_equal(rows$total, c(2, 1))
})

test_that("table_ssn_length cross-tabulates and flags mismatches in red", {
  check_inputs <- fixture_table_inputs()$check_inputs
  table <- table_ssn_length(check_inputs = check_inputs)
  rows <- table_data(table)
  lengths <- c("9 Digits", "1 to 8 Digits", "No Digits")

  expect_equal(rows$ssn_data_quality, names(ssn_expected_length()))
  expect_equal(
    sum(rows[lengths]),
    nrow(check_inputs$enrollment_client)
  )

  red <- table[["_styles"]] |>
    dplyr::filter(
      purrr::map_lgl(
        styles,
        function(style) identical(style$cell_text$color, report_palette()$fail)
      )
    )
  flagged <- paste(rows$ssn_data_quality[red$rownum], red$colname)

  expect_true("Full SSN reported No Digits" %in% flagged)
  expect_false(any(grepl("Full SSN reported 9 Digits", flagged)))
  expect_equal(
    sum(purrr::map2_dbl(red$rownum, red$colname, function(row, col) rows[[col]][row])),
    check_ssn_consistency(
      report_data = list(check_inputs = check_inputs)
    )$n_affected
  )
})

test_that("table_ssn_length handles zero rows", {
  rows <- table_data(
    table_ssn_length(
      check_inputs = list(
        enrollment_client = tibble::tibble(
          ssn_data_quality = character(),
          ssn_length = character()
        )
      )
    )
  )

  expect_equal(rows$note, "No records in this period")
})

test_that("table_ethnicity_selections has one row per count, zero to seven", {
  inputs <- fixture_table_inputs()
  rows <- table_data(
    table_ethnicity_selections(
      responses = inputs$responses,
      check_inputs = inputs$check_inputs
    )
  )

  expect_equal(rows$n_ethnicities, 0:7)
  # E3 and E5 selected no category, E1 and E2 one each
  expect_equal(rows$entries[1:3], c("2 (50.0%)", "2 (50.0%)", "0 (0.0%)"))
})

ethnicity_entries <- function(n) {
  tibble::tibble(
    element = "race_and_ethnicity",
    stage = "entry",
    enrollment_id = paste0("E", seq_len(n), recycle0 = TRUE)
  )
}

test_that("table_ethnicity_selections extends past seven categories", {
  rows <- table_data(
    table_ethnicity_selections(
      responses = ethnicity_entries(n = 2),
      check_inputs = list(
        ethnicity = tibble::tibble(
          personal_id = c("P1", "P2"),
          organization_id = 10L,
          n_ethnicities = c(9L, 1L)
        )
      )
    )
  )

  expect_equal(rows$n_ethnicities, 0:9)
  expect_equal(rows$entries[1:2], c("0 (0.0%)", "1 (50.0%)"))
})

test_that("table_ethnicity_selections counts entries without a record as zero", {
  rows <- table_data(
    table_ethnicity_selections(
      responses = ethnicity_entries(n = 4),
      check_inputs = list(
        ethnicity = tibble::tibble(
          personal_id = c("P1", "P1", "P2"),
          organization_id = 10L,
          n_ethnicities = c(2L, 2L, 0L)
        )
      )
    )
  )

  expect_equal(
    rows$entries[1:3],
    c("2 (50.0%)", "0 (0.0%)", "2 (50.0%)")
  )
})

test_that("table_ethnicity_selections handles nobody asked", {
  rows <- table_data(
    table_ethnicity_selections(
      responses = ethnicity_entries(n = 0),
      check_inputs = list(ethnicity = tibble::tibble())
    )
  )

  expect_equal(rows$note, "No client was asked this question in this period")
})

test_that("count_ethnicity_categories counts each category out of all entries", {
  inputs <- fixture_table_inputs()
  counts <- count_ethnicity_categories(
    responses = inputs$responses,
    check_inputs = inputs$check_inputs
  )
  n_entries <- sum(
    inputs$responses$element == "race_and_ethnicity" &
      inputs$responses$stage == "entry"
  )

  expect_equal(as.character(counts$ethnicity), c("Asian", "White"))
  expect_equal(counts$n, c(1L, 1L))
  expect_equal(counts$n_total, rep(n_entries, 2))
})

test_that("count_ethnicity_categories keeps zeros, most common first", {
  selections <- tibble::tibble(
    enrollment_id = c("E1", "E1", "E2"),
    ethnicity = factor(
      c("White", "Asian", "White"),
      levels = c("Asian", "Black", "White")
    )
  )
  counts <- count_ethnicity_categories(
    responses = tibble::tibble(
      element = "race_and_ethnicity",
      stage = "entry",
      enrollment_id = c("E1", "E2", "E3", "E4")
    ),
    check_inputs = list(ethnicity_selections = selections)
  )

  expect_equal(as.character(counts$ethnicity), c("White", "Asian", "Black"))
  expect_equal(counts$pct, c(0.5, 0.25, 0))
  # Multi-select: shares add up to more than the share who answered
  expect_gt(sum(counts$n), 2)
})

test_that("count_ethnicity_categories returns NULL with nobody asked", {
  expect_null(
    count_ethnicity_categories(
      responses = tibble::tibble(
        element = character(),
        stage = character()
      ),
      check_inputs = list(ethnicity_selections = tibble::tibble())
    )
  )
})

test_that("table_ethnicity_categories has one row per category", {
  inputs <- fixture_table_inputs()
  rows <- table_data(
    table_ethnicity_categories(
      responses = inputs$responses,
      check_inputs = inputs$check_inputs
    )
  )

  expect_equal(rows$ethnicity, c("Asian", "White"))
  expect_equal(rows$entries, c("1 (25.0%)", "1 (25.0%)"))
})

test_that("table_ethnicity_combinations counts combinations of two or more", {
  selections <- tibble::tibble(
    enrollment_id = c("E1", "E1", "E2", "E2", "E3", "E3", "E3", "E4"),
    personal_id = c("P1", "P1", "P2", "P2", "P3", "P3", "P3", "P4"),
    organization_id = 10L,
    ethnicity = c(
      "White", "Asian",
      "Asian", "White",
      "White", "Black", "Asian",
      "White"
    )
  )
  rows <- table_data(
    table_ethnicity_combinations(
      check_inputs = list(ethnicity_selections = selections)
    )
  )

  expect_equal(
    rows$combination,
    c("Asian +\\\nWhite", "Asian +\\\nBlack +\\\nWhite")
  )
  expect_equal(rows$n, c(2L, 1L))
  expect_named(rows, c("combination", "n"))
})

test_that("table_ethnicity_combinations handles single selections only", {
  rows <- table_data(
    table_ethnicity_combinations(
      check_inputs = fixture_table_inputs()$check_inputs
    )
  )

  expect_equal(rows$note, "No entry selected more than one category")
})

test_that("table_element_responses has one row per value and a column per stage", {
  inputs <- fixture_table_inputs()
  table <- table_element_responses(
    responses = inputs$responses,
    registry = inputs$registry,
    element = "physical_disability"
  )
  rows <- table_data(table)
  labels <- unlist(table[["_boxhead"]]$column_label)

  expect_equal(rows$response_value[1], "Yes")
  expect_equal(rows$group[1], response_label())
  expect_equal(rows$response_value[nrow(rows)], "Data not collected")
  expect_equal(unique(rows$group[!rows$is_response]), "No response")
  expect_true("2 (50.0%)" %in% c(rows$entry, rows$exit))
  stage_labels <- labels[stringr::str_detect(labels, "^Project")]

  expect_true("Response" %in% labels)

  expect_match(stage_labels[1], "^Project start \\(N = \\d+\\)$")
  expect_match(stage_labels[2], "^Project exit \\(N = \\d+\\)$")
  expect_equal(
    sum(rows$n_entry),
    as.numeric(stringr::str_extract(stage_labels[1], "\\d+"))
  )
})

test_that("table_element_responses shows zero rows for values nobody gave", {
  inputs <- fixture_table_inputs()
  rows <- table_data(
    table_element_responses(
      responses = inputs$responses,
      registry = inputs$registry,
      element = "veteran_status"
    )
  )

  # One valid answer and three standard non-responses, at one stage
  expect_equal(nrow(rows), 4)
  expect_false("exit" %in% names(rows))
  expect_true(any(rows$n_entry == 0))
  expect_true("0 (0.0%)" %in% rows$entry)

  # An age group nobody is in still gets a row
  rows <- table_data(
    table_element_responses(
      responses = inputs$responses,
      registry = inputs$registry,
      element = "date_of_birth"
    )
  )
  expect_equal(
    rows$response_value,
    c("0-5", "6-13", "14-17", "18-24", "25+", "Data not collected")
  )
  expect_equal(rows$n_entry[rows$response_value == "0-5"], 0)
})

test_that("table_element_responses dashes values a stage does not use", {
  inputs <- fixture_table_inputs()
  registry <- inputs$registry
  exit_row <- registry$element == "living_situation" & registry$stage == "exit"
  registry$response_values[exit_row] <- list(c("Rental", "Deceased"))
  rows <- table_data(
    table_element_responses(
      responses = inputs$responses,
      registry = registry,
      element = "living_situation"
    )
  )

  expect_equal(rows$response_value[1:2], c("Rental", "Deceased"))
  expect_equal(rows$entry[rows$response_value == "Deceased"], "—")
  expect_true(is.na(rows$n_entry[rows$response_value == "Deceased"]))
  expect_equal(rows$exit[rows$response_value == "Deceased"], "0 (0.0%)")
})

test_that("table_element_responses says when no client was asked", {
  inputs <- fixture_table_inputs()
  rows <- table_data(
    table_element_responses(
      responses = inputs$responses[0, ],
      registry = inputs$registry,
      element = "physical_disability"
    )
  )

  expect_equal(rows$note, "No client was asked this question in this period")
})

example_checks <- function() {
  dplyr::bind_rows(
    new_check(
      area = "Income",
      check = "Staged",
      n_affected = 0,
      n_total = 24,
      stage = "entry"
    ),
    new_check(
      area = "Income",
      check = "Staged",
      n_affected = 2,
      n_total = 23,
      stage = "exit"
    ),
    new_check(
      area = "Integrity",
      check = "Unstaged",
      n_affected = 3,
      n_total = NA_real_
    ),
    new_check(
      area = "Benefits",
      check = "Benefits check",
      n_affected = 1,
      n_total = 4,
      element = "income",
      stage = "entry"
    )
  )
}

test_that("table_checks puts both stages of a check on one row", {
  table <- table_checks(
    checks = example_checks(),
    area = "Income"
  )
  rows <- table_data(table)

  expect_equal(rows$check, "Staged")
  expect_equal(
    unlist(table[["_boxhead"]]$column_label)[1:3],
    c("Check", "Project start", "Project exit")
  )
  expect_equal(rows$entry, "✓ 0 of 24")
  expect_equal(rows$exit, "✗ 2 of 23")
  expect_equal(rows$status_entry, "pass")
  expect_equal(rows$status_exit, "fail")
  expect_false("result" %in% names(rows))
})

test_that("table_checks gives checks without a stage a result column", {
  rows <- table_data(
    table_checks(
      checks = example_checks(),
      area = "Integrity",
      element = NA
    )
  )

  expect_equal(rows$check, "Unstaged")
  expect_equal(rows$result, "✗ 3")
  expect_false(any(c("entry", "exit") %in% names(rows)))
})

test_that("table_checks shows only the stages its checks use and filters by element", {
  rows <- table_data(
    table_checks(
      checks = example_checks(),
      area = c("Integrity", "Benefits"),
      element = "income"
    )
  )

  expect_equal(rows$check, "Benefits check")
  expect_equal(rows$entry, "✗ 1 of 4")
  expect_false("exit" %in% names(rows))
})

test_that("table_checks marks a stage one check lacks when another has it", {
  checks <- dplyr::bind_rows(
    new_check(
      area = "Services",
      check = "Both stages",
      n_affected = 0,
      n_total = 5,
      stage = "entry"
    ),
    new_check(
      area = "Services",
      check = "Both stages",
      n_affected = 1,
      n_total = 4,
      stage = "exit"
    ),
    new_check(
      area = "Services",
      check = "Entry only",
      n_affected = 0,
      n_total = 5,
      stage = "entry"
    )
  )
  rows <- table_data(
    table_checks(
      checks = checks,
      area = "Services"
    )
  )

  expect_equal(rows$exit[rows$check == "Entry only"], "—")
})

test_that("count_element_values lists answers most common first, scales in order", {
  inputs <- fixture_table_inputs()
  registry <- inputs$registry
  responses <- tibble::tibble(
    element = "sex",
    stage = "entry",
    response_value = c("Man", "Woman", "Woman", "Data not collected"),
    is_response = c(TRUE, TRUE, TRUE, FALSE)
  )
  registry$response_values[registry$element == "sex"] <- list(
    c("Man", "Woman", "Other")
  )
  values <- count_element_values(
    responses = responses,
    registry = registry,
    element = "sex"
  )

  expect_equal(
    as.character(values$response_value),
    c("Woman", "Man", "Other", standard_non_response_values())
  )

  responses$element <- "date_of_birth"
  responses$response_value <- c("25+", "6-13", "6-13", "Data not collected")
  values <- count_element_values(
    responses = responses,
    registry = registry,
    element = "date_of_birth"
  )
  expect_equal(
    as.character(values$response_value),
    c("0-5", "6-13", "14-17", "18-24", "25+", "Data not collected")
  )
})

test_that("table_element_responses drops zero answers from long lists only", {
  inputs <- fixture_table_inputs()
  registry <- inputs$registry
  entry_row <- registry$element == "living_situation" & registry$stage == "entry"
  registry$response_values[entry_row] <- list(
    c("Rental", paste0("Unused ", seq_len(max_values_with_zeros())))
  )
  rows <- table_data(
    table_element_responses(
      responses = inputs$responses,
      registry = registry,
      element = "living_situation"
    )
  )

  expect_false(any(stringr::str_detect(rows$response_value, "^Unused")))
  expect_true(all(standard_non_response_values() %in% rows$response_value))
})

test_that("table_element_responses bolds non-responses without shading", {
  inputs <- fixture_table_inputs()
  table <- table_element_responses(
    responses = inputs$responses,
    registry = inputs$registry,
    element = "physical_disability"
  )
  styles <- unlist(lapply(table[["_styles"]]$styles, names))

  expect_false("cell_fill" %in% styles)
  expect_true("cell_text" %in% styles)
})

test_that("table_element_responses can tabulate one stage", {
  inputs <- fixture_table_inputs()
  rows <- table_data(
    table_element_responses(
      responses = inputs$responses,
      registry = inputs$registry,
      element = "living_situation",
      stage = "exit"
    )
  )

  expect_true("exit" %in% names(rows))
  expect_false("entry" %in% names(rows))

  entry_rows <- table_data(
    table_element_responses(
      responses = inputs$responses,
      registry = inputs$registry,
      element = "living_situation",
      stage = "entry"
    )
  )
  expect_false("No exit interview completed" %in% entry_rows$response_value)
  expect_false(any(entry_rows$entry == "—"))
})

test_that("table_relationship_by_age crosses every relationship and age group", {
  inputs <- fixture_table_inputs()
  table <- table_relationship_by_age(
    responses = inputs$responses,
    registry = inputs$registry
  )
  rows <- table_data(table)
  ages <- setdiff(names(rows), "relationship_to_ho_h")
  entries <- inputs$responses |>
    dplyr::filter(element == "relationship_to_ho_h", stage == "entry")

  expect_equal(
    ages,
    c("0-5", "6-13", "14-17", "18-24", "25+", "Data not collected")
  )
  expect_true("Data not collected" %in% rows$relationship_to_ho_h)
  expect_equal(sum(rows[ages]), nrow(entries))
})

test_that("table_relationship_by_age flags heads of household under 14", {
  responses <- tibble::tibble(
    enrollment_id = rep(c("E1", "E2", "E3"), each = 2),
    personal_id = rep(c("P1", "P2", "P3"), each = 2),
    organization_id = 1L,
    project_id = "1",
    element = rep(c("relationship_to_ho_h", "date_of_birth"), times = 3),
    stage = "entry",
    response_value = c(
      "Self (head of household)", "6-13",
      "Self (head of household)", "18-24",
      "Head of household's child", "0-5"
    )
  )
  registry <- create_element_registry() |>
    dplyr::mutate(
      response_values = purrr::map(
        element,
        function(element) {
          switch(
            element,
            date_of_birth = c("0-5", "6-13", "14-17", "18-24", "25+"),
            relationship_to_ho_h = c(
              "Self (head of household)",
              "Head of household's child"
            ),
            character()
          )
        }
      )
    )
  table <- table_relationship_by_age(
    responses = responses,
    registry = registry
  )
  rows <- table_data(table)

  red <- table[["_styles"]] |>
    dplyr::filter(
      purrr::map_lgl(
        styles,
        function(style) identical(style$cell_text$color, report_palette()$fail)
      )
    )

  expect_equal(
    paste(rows$relationship_to_ho_h[red$rownum], red$colname),
    "Self (head of household) 6-13"
  )
})

test_that("table_file_response_rates gives n (%) per stage with a shared N in the header", {
  inputs <- fixture_table_inputs()
  rates <- summarise_response_rates(
    responses = inputs$responses,
    registry = inputs$registry
  )
  table <- table_file_response_rates(
    rates = rates,
    file = "Disabilities.csv"
  )
  shown <- dplyr::filter(rates, file == "Disabilities.csv")
  entry <- dplyr::filter(shown, stage == "entry")
  data <- table[["_data"]]

  expect_s3_class(table, "gt_tbl")
  expect_equal(data$label, unique(shown$label))
  expect_equal(
    data$entry,
    dplyr::if_else(
      entry$n_total == 0,
      paste0(entry$n_response, " (—)"),
      paste0(
        entry$n_response,
        " (",
        scales::percent(entry$pct_response, accuracy = 0.1),
        ")"
      )
    )
  )
  expect_equal(
    table[["_boxhead"]]$column_label[table[["_boxhead"]]$var == "entry"][[1]],
    paste0("Project start (N = ", entry$n_total[[1]], ")")
  )
})

test_that("table_file_response_rates gives each cell its N when the N differ", {
  rates <- tibble::tibble(
    file = "X.csv",
    label = c("A", "B"),
    stage = "entry",
    n_response = c(1L, 2L),
    n_total = c(4L, 5L),
    pct_response = c(0.25, 0.4)
  )
  table <- table_file_response_rates(
    rates = rates,
    file = "X.csv"
  )

  expect_equal(table[["_data"]]$entry, c("1 of 4 (25.0%)", "2 of 5 (40.0%)"))
  expect_equal(
    table[["_boxhead"]]$column_label[table[["_boxhead"]]$var == "entry"][[1]],
    "Project start"
  )
})

test_that("table_file_response_rates keeps only the given elements", {
  rates <- tibble::tibble(
    file = "X.csv",
    element = c("a", "b", "c"),
    label = c("A", "B", "C"),
    stage = "entry",
    n_response = c(1L, 2L, 3L),
    n_total = 4L,
    pct_response = c(0.25, 0.5, 0.75)
  )
  table <- table_file_response_rates(
    rates = rates,
    file = "X.csv",
    elements = c("a", "c")
  )

  expect_equal(table[["_data"]]$label, c("A", "C"))
})

test_that("table_record_completeness has one row per category and column per stage", {
  inputs <- fixture_table_inputs()
  table <- table_record_completeness(
    responses = inputs$responses,
    registry = inputs$registry,
    file = "Disabilities.csv"
  )
  counts <- count_record_completeness(
    responses = inputs$responses,
    registry = inputs$registry,
    file = "Disabilities.csv"
  )
  data <- table[["_data"]]

  expect_s3_class(table, "gt_tbl")
  expect_equal(data$category, levels(counts$category))
  expect_equal(data$n_entry, dplyr::filter(counts, stage == "entry")$n)
})
