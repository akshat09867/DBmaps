library(testthat)
library(data.table)

customers_data <- data.table(
  customer_id = c("c1", "c2", "c3"),
  region = c("NA", "EU", "NA")
)
transactions_data <- data.table(
  transaction_id = 1:4,
  customer_id = c("c1", "c2", "c1", "c3"),
  price = c(10, 20, 15, 5),
  quantity = c(1, 2, 1, 3)
)
views_data <- data.table(
  view_id = 1:4,
  customer_id = c("c1", "c2", "c3", "c1")
)

data_list_complete <- list(
  customers = customers_data,
  transactions = transactions_data,
  views = views_data
)

customers_meta <- table_info(
  "customers", "c.csv", "customer_id",
  list(list(
    OutcomeName = "CustomerCount", ValueExpression = 1,
    AggregationMethods = list(list(
      AggregatedName = "CountByRegion", AggregationFunction = "count", GroupingVariables = "region"
    ))
  ))
)
transactions_meta <- table_info(
  "transactions", "t.csv", "transaction_id",
  key_outcome_specs = list(list(
    OutcomeName = "Revenue", ValueExpression = quote(price * quantity),
    AggregationMethods = list(list(
      AggregatedName = "RevenueByCustomer", AggregationFunction = "sum", GroupingVariables = "customer_id"
    ))
  ))
)
views_meta <- table_info(
  "views", "v.csv", "view_id",
  key_outcome_specs = list(list(
    OutcomeName = "ViewCount", ValueExpression = 1,
    AggregationMethods = list(list(
      AggregatedName = "ViewsByCustomer", AggregationFunction = "count", GroupingVariables = "customer_id"
    ))
  ))
)
master_metadata <- rbindlist(list(customers_meta, transactions_meta, views_meta))


# --- Test Cases ---

test_that("executes a simple aggregation and merge plan correctly", {
  plan <- create_join_plan(
    base_table = "customers",
    selections = list(
      customers = c("customer_id", "region"),
      transactions = "RevenueByCustomer"
    ),
    metadata_dt = master_metadata
  )

  result_dt <- suppressMessages(
    execute_join_plan(plan, data_list_complete)
  )

  expected_dt <- data.table(
    customer_id = c("c1", "c2", "c3"),
    region = c("NA", "EU", "NA"),
    RevenueByCustomer = c(25, 40, 15) # c1: 10*1 + 15*1 = 25; c2: 20*2 = 40; c3: 5*3 = 15
  )
  setkey(expected_dt, customer_id)
  setkey(result_dt, customer_id)

  expect_s3_class(result_dt, "data.table")
  expect_equal(nrow(result_dt), 3)
  expect_named(result_dt, c("customer_id", "region", "RevenueByCustomer"))
  expect_equal(result_dt, expected_dt)
})

test_that("executes a multi-merge plan correctly", {
  plan <- create_join_plan(
    base_table = "customers",
    selections = list(
      customers = c("customer_id"),
      transactions = "RevenueByCustomer",
      views = "ViewsByCustomer"
    ),
    metadata_dt = master_metadata
  )

  result_dt <- suppressMessages(
    execute_join_plan(plan, data_list_complete)
  )

  expected_dt <- data.table(
    customer_id = c("c1", "c2", "c3"),
    RevenueByCustomer = c(25, 40, 15),
    ViewsByCustomer = c(2L, 1L, 1L) # c1 has 2 views, c2 and c3 have 1
  )
  setkey(expected_dt, customer_id)
  setkey(result_dt, customer_id)

  expect_equal(nrow(result_dt), 3)
  expect_named(result_dt, c("customer_id", "RevenueByCustomer", "ViewsByCustomer"))
  expect_equal(result_dt, expected_dt)
})

test_that("executes bridge plans, stats::median, and preserves unmatched rows", {
  cust_dt <- data.table(customer_id = c("c1", "c2", "c3"), region = c("East", "West", "East"))
  ord_dt  <- data.table(order_id = 1:3, customer_id = c("c1", "c1", "c2"), amount = c(10, 30, 50))
  item_dt <- data.table(order_id = c(1L, 2L, 3L), prod_id = c("p1", "p2", "p1"), qty = c(2, 4, 6))
  prod_dt <- data.table(prod_id = c("p1", "p2"), category = c("Book", "Pen"))

  reg <- rbindlist(list(
    table_info("customers", "c.csv", "customer_id", list(
      list(OutcomeName = "Reg", ValueExpression = quote(region), AggregationMethods = list(
        list(AggregatedName = "region", AggregationFunction = "first", GroupingVariables = "customer_id")
      ))
    )),
    table_info("orders", "o.csv", "order_id", list(
      list(OutcomeName = "MedSpend", ValueExpression = quote(amount), AggregationMethods = list(
        list(AggregatedName = "MedianOrderAmount", AggregationFunction = "median", GroupingVariables = "customer_id")
      ))
    )),
    table_info("items", "i.csv", c("order_id", "prod_id"), list(
      list(OutcomeName = "Qty", ValueExpression = quote(qty), AggregationMethods = list(
        list(AggregatedName = "qty", AggregationFunction = "first", GroupingVariables = "order_id")
      ))
    )),
    table_info("products", "p.csv", "prod_id", list(
      list(OutcomeName = "Cat", ValueExpression = quote(category), AggregationMethods = list(
        list(AggregatedName = "category", AggregationFunction = "first", GroupingVariables = "prod_id")
      ))
    ))
  ))

  data_all <- list(customers = cust_dt, orders = ord_dt, items = item_dt, products = prod_dt)

  # 1. stats::median works inside baseenv() sandbox and leaves c3 as NA
  med_plan <- create_join_plan(
    base_table = "customers",
    selections = list(customers = c("customer_id", "region"), orders = "MedianOrderAmount"),
    metadata_dt = reg,
    tables_dis = data_all
  )
  med_res <- suppressMessages(execute_join_plan(med_plan, data_all))
  setkey(med_res, customer_id)

  expect_equal(med_res["c1", MedianOrderAmount], 20)
  expect_equal(med_res["c2", MedianOrderAmount], 50)
  expect_true(is.na(med_res["c3", MedianOrderAmount]))

  # 2. Multi-hop BRIDGE execution (customers -> orders -> items -> products)
  bridge_plan <- create_join_plan(
    base_table = "customers",
    selections = list(customers = "customer_id", products = "category"),
    metadata_dt = reg,
    tables_dis = data_all
  )
  bridge_res <- suppressMessages(execute_join_plan(bridge_plan, data_all))

  expect_equal(sort(bridge_res[customer_id == "c1", category]), c("Book", "Pen"))
  expect_equal(bridge_res[customer_id == "c2", category], "Book")
  expect_true(is.na(bridge_res[customer_id == "c3", category]))
})

test_that("execution is isolated and does not affect the global environment", {
  rm(list = ls(pattern = "^agg_|^merged_|^final_data"), envir = .GlobalEnv)
  expect_false(exists("agg_transactions", envir = .GlobalEnv))
  expect_false(exists("merged_step_2", envir = .GlobalEnv))
  expect_false(exists("final_data", envir = .GlobalEnv))

  plan <- create_join_plan(
    base_table = "customers",
    selections = list(customers = "region", transactions = "RevenueByCustomer"),
    metadata_dt = master_metadata
  )
  result <- suppressMessages(
    execute_join_plan(plan, data_list_complete)
  )

  expect_false(exists("agg_transactions", envir = .GlobalEnv))
  expect_false(exists("merged_step_2", envir = .GlobalEnv))
  expect_false(exists("final_data", envir = .GlobalEnv))

  expect_s3_class(result, "data.table")
})

test_that("fails with a clear error if a source data table is missing", {
  plan <- create_join_plan(
    base_table = "customers",
    selections = list(customers = "region", transactions = "RevenueByCustomer"),
    metadata_dt = master_metadata
  )

  data_list_incomplete <- list(
    customers = customers_data
  )

  expect_error(
    suppressMessages(execute_join_plan(plan, data_list_incomplete)),
    "object 'transactions' not found"
  )
})
