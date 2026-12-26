library(testthat)
library(data.table)

customers_meta <- table_info(
  "customers", "c.csv", "customer_id",
  list(list(
    OutcomeName = "CustomerCount", ValueExpression = 1,
    AggregationMethods = list(list(
      AggregatedName = "CountByRegion", AggregationFunction = "count", GroupingVariables = "region"
    ))
  ))
)

products_meta <- table_info(
  "products", "p.csv", "product_id",
  list(list(
    OutcomeName = "ProductCount", ValueExpression = 1,
    AggregationMethods = list(list(
      AggregatedName = "CountByCategory", AggregationFunction = "count", GroupingVariables = "category"
    ))
  ))
)

transactions_meta <- table_info(
  "transactions", "t.csv", "trans_id",
  list(list(
    OutcomeName = "Revenue", ValueExpression = quote(price * qty),
    AggregationMethods = list(
      list(AggregatedName = "RevenueByCustomer", AggregationFunction = "sum", GroupingVariables = "customer_id"),
      list(AggregatedName = "RevenueByProduct",  AggregationFunction = "sum", GroupingVariables = "product_id")
    )
  ))
)

views_meta <- table_info(
  "views", "v.csv", "view_id",
  list(list(
    OutcomeName = "ViewCount", ValueExpression = 1,
    AggregationMethods = list(list(
      AggregatedName = "ViewsByCustomer", AggregationFunction = "count", GroupingVariables = "customer_id"
    ))
  ))
)

master_metadata <- create_metadata_registry()
master_metadata <- add_table(master_metadata, customers_meta)
master_metadata <- add_table(master_metadata, products_meta)
master_metadata <- add_table(master_metadata, views_meta)
master_metadata <- add_table(master_metadata, transactions_meta)
test_join_map   <- map_join_paths(master_metadata)


# --- Test Cases ---

test_that("generates a correct plan for a single aggregation and merge", {
  plan <- create_join_plan(
    base_table  = "customers",
    selections  = list(customers = "region", transactions = "RevenueByCustomer"),
    metadata_dt = master_metadata,
    join_map    = test_join_map
  )

  expect_equal(nrow(plan), 3)
  expect_equal(plan$operation, c("AGGREGATE", "MERGE", "SELECT"))
  expect_equal(plan$target, c("agg_transactions", "merged_step_2", "final_data"))
  expect_true(grepl("transactions[, .(RevenueByCustomer = sum(price * qty, na.rm = TRUE)), by = .(customer_id)]",
                    plan$code[1], fixed = TRUE))
  expect_true(grepl("agg_transactions", plan$code[2], fixed = TRUE))
  expect_true(grepl("merged_step_2", plan$code[3], fixed = TRUE))
})

test_that("generates a correct plan for multiple merges", {
  plan <- create_join_plan(
    base_table = "customers",
    selections = list(
      customers    = "region",
      transactions = "RevenueByCustomer",
      views        = "ViewsByCustomer"
    ),
    metadata_dt = master_metadata,
    join_map    = test_join_map
  )

  expect_equal(nrow(plan), 5)
  expect_equal(plan$operation, c("AGGREGATE", "MERGE", "AGGREGATE", "MERGE", "SELECT"))
  expect_equal(plan$target, c("agg_transactions", "merged_step_2", "agg_views", "merged_step_4", "final_data"))
  expect_true(grepl("views[, .(ViewsByCustomer = .N), by = .(customer_id)]", plan$code[3], fixed = TRUE))
  expect_true(grepl("merged_step_2", plan$code[4], fixed = TRUE))
  expect_true(grepl("merged_step_4", plan$code[5], fixed = TRUE))
})

test_that("bridges intermediate tables for multi-hop paths", {
  # customers -> transactions -> products (transactions not selected -> BRIDGE)
  plan <- create_join_plan(
    base_table  = "customers",
    selections  = list(customers = "region", products = "category"),
    metadata_dt = master_metadata,
    join_map    = test_join_map
  )

  expect_equal(plan$operation, c("BRIDGE", "MERGE", "AGGREGATE", "MERGE", "SELECT"))
  expect_equal(plan$target[1], "bridge_transactions")
  expect_true(grepl("unique(transactions[, .(customer_id, product_id)])", plan$code[1], fixed = TRUE))
  expect_true(grepl("agg_products <- products[, .(category = data.table::first(category)), by = .(product_id)]",
                    plan$code[3], fixed = TRUE))
})

test_that("handles intermediate-and-terminal tables according to allow_cartesian", {
  selections <- list(
    customers    = "region",
    transactions = "RevenueByCustomer",
    products     = "category"
  )

  # allow_cartesian = FALSE warns and skips transactions, bridging straight to products
  expect_warning(
    safe_plan <- create_join_plan(
      base_table      = "customers",
      selections      = selections,
      metadata_dt     = master_metadata,
      join_map        = test_join_map,
      allow_cartesian = FALSE
    ),
    "Cannot safely aggregate 'transactions'"
  )
  expect_false(any(safe_plan$target == "agg_transactions"))
  expect_false(grepl("RevenueByCustomer", safe_plan$code[nrow(safe_plan)], fixed = TRUE))

  # allow_cartesian = TRUE aggregates RevenueByCustomer and bridges downstream keys
  expect_warning(
    cart_plan <- create_join_plan(
      base_table      = "customers",
      selections      = selections,
      metadata_dt     = master_metadata,
      join_map        = test_join_map,
      allow_cartesian = TRUE
    ),
    "aggregating first"
  )
  expect_equal(cart_plan$operation, c("AGGREGATE", "MERGE", "BRIDGE", "MERGE", "AGGREGATE", "MERGE", "SELECT"))
  expect_true(grepl("RevenueByCustomer", cart_plan$code[nrow(cart_plan)], fixed = TRUE))
  expect_true(grepl("category", cart_plan$code[nrow(cart_plan)], fixed = TRUE))
})

test_that("handles requests with no aggregations needed", {
  # Requesting only columns from the base table
  plan <- create_join_plan(
    base_table  = "customers",
    selections  = list(customers = c("customer_id", "region")),
    metadata_dt = master_metadata,
    join_map    = test_join_map
  )

  expect_equal(nrow(plan), 1)
  expect_equal(plan$operation, "SELECT")
  expect_true(grepl("customers[, .SD, .SDcols", plan$code, fixed = TRUE))
})

test_that("validates inputs, unsupported aggregations, and unreachable targets", {
  expect_error(
    create_join_plan(123, list(customers = "region"), master_metadata, test_join_map),
    "'base_table' must be a single character string."
  )
  expect_error(
    create_join_plan("customers", list("region"), master_metadata, test_join_map),
    "'selections' must be a named list."
  )
  expect_error(
    create_join_plan("customers", list(customers = "region"), "not_a_dt", test_join_map),
    "'metadata_dt' must be a data.table."
  )

  bad_meta <- table_info(
    "customers", "c.csv", "customer_id",
    list(list(
      OutcomeName = "x", ValueExpression = 1,
      AggregationMethods = list(list(
        AggregatedName = "y", AggregationFunction = "z", GroupingVariables = "region"
      ))
    ))
  )
  expect_error(
    create_join_plan("customers", list(customers = "region"), bad_meta, test_join_map),
    "Unsupported aggregation(s): z",
    fixed = TRUE
  )

  expect_warning(
    plan <- create_join_plan(
      base_table  = "customers",
      selections  = list(customers = "region", unknown_table = "col"),
      metadata_dt = master_metadata,
      join_map    = test_join_map
    ),
    "Target table(s) not found in join graph: unknown_table",
    fixed = TRUE
  )
  expect_equal(nrow(plan), 1)
  expect_equal(plan$operation, "SELECT")
})
