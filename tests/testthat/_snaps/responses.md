# build_responses rejects unknown columns

    Code
      build_responses(registry = inputs$registry, sources = inputs$sources,
      population = inputs$population)
    Condition
      Error in `validate_registry_sources()`:
      ! The element registry refers to data that does not exist.
      x veteran_status (entry): `enrollment_client` has no column `nope`

