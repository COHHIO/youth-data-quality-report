test_that("read_config derives All Grantees", {
  config <- make_fixture_config()
  all_grantees <- config$grantees[[1]]

  expect_equal(all_grantees$name, "All Grantees")
  expect_true(all_grantees$is_all_grantees)
  expect_equal(all_grantees$project_ids, c("1", "2", "4", "99"))
  expect_false(config$grantees[[2]]$is_all_grantees)
})

test_that("read_config parses the period", {
  config <- make_fixture_config()

  expect_equal(config$period$start, as.Date("2026-07-01"))
  expect_equal(config$period$end, as.Date("2026-09-30"))
})

test_that("read_config rejects start after end", {
  file <- write_fixture_yaml(
    text = c(
      "period: {start: 2026-09-30, end: 2026-07-01}",
      "grantees:",
      "  - name: Grantee A",
      "    projects: [{id: 1, name: Project A}]"
    )
  )

  expect_snapshot(read_config(file = file), error = TRUE)
})

test_that("read_config rejects a project assigned to two grantees", {
  file <- write_fixture_yaml(
    text = c(
      "period: {start: 2026-07-01, end: 2026-09-30}",
      "grantees:",
      "  - name: Grantee A",
      "    projects: [{id: 1, name: Project A}]",
      "  - name: Grantee B",
      "    projects: [{id: 1, name: Project A}]"
    )
  )

  expect_snapshot(read_config(file = file), error = TRUE)
})

test_that("read_config rejects a project without id", {
  file <- write_fixture_yaml(
    text = c(
      "period: {start: 2026-07-01, end: 2026-09-30}",
      "grantees:",
      "  - name: Grantee A",
      "    projects: [{name: Project A}]"
    )
  )

  expect_snapshot(read_config(file = file), error = TRUE)
})

test_that("get_grantee matches names with punctuation", {
  config <- make_fixture_config()
  grantee <- get_grantee(
    config = config,
    name = "Family & Community Services, Inc."
  )

  expect_equal(grantee$project_ids, c("4", "99"))
})

test_that("get_grantee lists valid names on a miss", {
  config <- make_fixture_config()

  expect_snapshot(
    get_grantee(
      config = config,
      name = "Nope"
    ),
    error = TRUE
  )
})

test_that("migrate_config_to_ids resolves names", {
  file <- write_fixture_yaml(
    text = c(
      "organizations:",
      "  - name: All Grantees",
      "  - name: Grantee A",
      "    programs:",
      "      - Project A",
      "      - Missing Name"
    )
  )

  expect_warning(
    unresolved <- migrate_config_to_ids(
      file = file,
      dm = make_fixture_dm()
    )
  )
  config <- read_config(file = file)

  expect_equal(length(config$grantees), 2)
  expect_equal(config$grantees[[2]]$name, "Grantee A")
  expect_equal(config$grantees[[2]]$project_ids, "1")
  expect_equal(unresolved$name, "Missing Name")
})

test_that("read_config accepts a grantee with no projects", {
  file <- write_fixture_yaml(
    text = c(
      "period: {start: 2026-07-01, end: 2026-09-30}",
      "grantees:",
      "  - name: Grantee A",
      "    projects: [{id: 1, name: Project A}]",
      "  - name: Grantee B",
      "    projects: []"
    )
  )
  config <- read_config(file = file)

  expect_equal(config$grantees[[3]]$project_ids, character())
  expect_equal(config$grantees[[1]]$project_ids, "1")
})

test_that("check_config_coverage flags each issue", {
  expect_warning(
    coverage <- check_config_coverage(
      dm = make_fixture_dm(),
      config = make_fixture_config()
    ),
    class = "rlang_warning"
  )
  issues <- coverage |>
    dplyr::arrange(issue, project_id)

  expect_equal(
    paste(issues$issue, issues$project_id, sep = "/"),
    c(
      "config_name_mismatch/4",
      "config_project_inactive/4",
      "config_project_not_found/99",
      "project_not_in_config/3"
    )
  )

  unmapped <- dplyr::filter(coverage, issue == "project_not_in_config")
  expect_equal(unmapped$probable_grantee, "Grantee A")
  expect_equal(unmapped$organization_id, "10")

  mismatch <- dplyr::filter(coverage, issue == "config_name_mismatch")
  expect_equal(mismatch$project_name, "Project D")
  expect_equal(mismatch$config_name, "Project D (old name)")
  expect_equal(mismatch$grantee, "Family & Community Services, Inc.")
})

test_that("read_config rejects duplicate grantee names", {
  file <- write_fixture_yaml(
    text = c(
      "period: {start: 2026-07-01, end: 2026-09-30}",
      "grantees:",
      "  - name: Grantee A",
      "    projects: [{id: 1, name: Project A}]",
      "  - name: Grantee A",
      "    projects: [{id: 2, name: Project B}]",
      "  - name: All Grantees",
      "    projects: [{id: 3, name: Project C}]"
    )
  )

  expect_snapshot(read_config(file = file), error = TRUE)
})

test_that("grantees_to_render skips grantees without projects", {
  file <- write_fixture_yaml(
    text = c(
      "period: {start: 2026-07-01, end: 2026-09-30}",
      "grantees:",
      "  - name: Grantee A",
      "    projects: [{id: 1, name: Project A}]",
      "  - name: Grantee B",
      "    projects: []"
    )
  )
  config <- read_config(file = file)

  expect_warning(
    grantees <- grantees_to_render(config = config),
    regexp = "Grantee B"
  )
  expect_equal(
    purrr::map_chr(grantees, "name"),
    c("All Grantees", "Grantee A")
  )
})
