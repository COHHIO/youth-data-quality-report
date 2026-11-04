# read_config rejects start after end

    Code
      read_config(file = file)
    Condition
      Error in `parse_config_period()`:
      ! period start must be on or before end.
      x Start is "2026-09-30", end is "2026-07-01".

# read_config rejects a project assigned to two grantees

    Code
      read_config(file = file)
    Condition
      Error in `validate_unique_projects()`:
      ! Each project can belong to only one grantee.
      x Project ID "1" is assigned more than once.

# read_config rejects a project without id

    Code
      read_config(file = file)
    Condition
      Error in `validate_project_ids()`:
      ! Every project in '_config.yml' needs an id.
      x Grantee A: Project A

# get_grantee lists valid names on a miss

    Code
      get_grantee(config = config, name = "Nope")
    Condition
      Error in `get_grantee()`:
      ! Unknown grantee "Nope".
      i Valid grantees: "All Grantees", "Grantee A", and "Family & Community Services, Inc.".

# read_config rejects duplicate grantee names

    Code
      read_config(file = file)
    Condition
      Error in `validate_grantee_names()`:
      ! Invalid grantee names in '_config.yml'.
      x Grantee name "Grantee A" is used more than once.
      x "All Grantees" is derived from the other grantees and cannot be listed.

