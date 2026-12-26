library(testthat)
library(data.table)

# Metadata Generation
customers_meta <- table_info("customers", "c.csv", "customer_id", list(list(OutcomeName="x", ValueExpression=1, AggregationMethods=list(list(AggregatedName="y", AggregationFunction="z", GroupingVariables="region")))))
products_meta  <- table_info("products",  "p.csv", "product_id",  list(list(OutcomeName="x", ValueExpression=1, AggregationMethods=list(list(AggregatedName="y", AggregationFunction="z", GroupingVariables="category")))))
multi_dim_meta <- table_info("multi_dim", "m.csv", c("dim1", "dim2"), list(list(OutcomeName="x", ValueExpression=1, AggregationMethods=list(list(AggregatedName="y", AggregationFunction="z", GroupingVariables="dim1")))))
transactions_meta <- table_info("transactions", "t.csv", "trans_id", list(
  list(OutcomeName="rev", ValueExpression=1, AggregationMethods=list(
    list(AggregatedName="a", AggregationFunction="sum", GroupingVariables="customer_id"),
    list(AggregatedName="b", AggregationFunction="sum", GroupingVariables="product_id"),
    list(AggregatedName="c", AggregationFunction="sum", GroupingVariables=c("dim1", "dim2"))
  ))
))

# Mismatched names metadata for inferred tests
inventory_meta <- table_info("inventory", "i.csv", "sku",      list(list(OutcomeName="x", ValueExpression=1, AggregationMethods=list(list(AggregatedName="y", AggregationFunction="z", GroupingVariables="category")))))
orders_meta    <- table_info("orders",    "o.csv", "order_id", list(list(OutcomeName="x", ValueExpression=1, AggregationMethods=list(list(AggregatedName="y", AggregationFunction="z", GroupingVariables="customer_reference")))))

# Data Generation
customers_data    <- data.table(customer_id = c("c1", "c2", "c3"))
products_data     <- data.table(product_id = c("p1", "p2"))
inventory_data    <- data.table(sku = c("s1", "s2", "s3"))
multi_dim_data    <- data.table(dim1 = "a", dim2 = "b")
transactions_data <- data.table(trans_id=1:4, customer_id=c("c1","c2","c1","c3"), product_id=c("p1","p1","p2","p2"), dim1="a", dim2="b")
orders_data       <- data.table(order_id=1:2, customer_reference=c("s1","s2"))


# --- Test Cases ---

test_that("finds basic single-key metadata joins", {
  meta <- rbindlist(list(customers_meta, products_meta, transactions_meta))
  paths <- map_join_paths(meta)

  expect_named(paths, c("table_from", "table_to", "key_from", "key_to"))
  expect_equal(nrow(paths), 2)
  expect_true(any(
    paths$table_from == "transactions" &
      paths$table_to == "customers" &
      vapply(paths$key_from, identical, logical(1), "customer_id")
  ))
  expect_true(any(
    paths$table_from == "transactions" &
      paths$table_to == "products" &
      vapply(paths$key_from, identical, logical(1), "product_id")
  ))
})

test_that("finds multi-key metadata joins", {
  meta <- rbindlist(list(multi_dim_meta, transactions_meta))
  paths <- map_join_paths(meta)

  expect_equal(nrow(paths), 1)
  expect_equal(paths$table_from, "transactions")
  expect_equal(paths$table_to, "multi_dim")
  expect_equal(paths$key_from[[1]], c("dim1", "dim2"))
  expect_equal(paths$key_to[[1]], c("dim1", "dim2"))
})

test_that("handles no possible joins gracefully", {
  meta <- rbindlist(list(customers_meta, products_meta))
  expect_warning(paths <- map_join_paths(meta), "No potential join paths were found.")
  expect_equal(nrow(paths), 0)
})

test_that("combines and de-duplicates metadata and inferred joins correctly", {
  # transactions references customers (also in metadata -> deduplicated)
  # and inventory via product_sku -> sku (inferred from data)
  transactions_with_sku_ref <- data.table(
    trans_id    = 1:2,
    customer_id = c("c1", "c2"),
    product_sku = c("s1", "s3")
  )

  trans_sku_meta <- table_info("transactions", "t.csv", "trans_id", list(
    list(OutcomeName="rev", ValueExpression=1, AggregationMethods=list(
      list(AggregatedName="a", AggregationFunction="sum", GroupingVariables="customer_id"),
      list(AggregatedName="b", AggregationFunction="sum", GroupingVariables="product_sku")
    ))
  ))

  meta <- rbindlist(list(customers_meta, inventory_meta, trans_sku_meta))
  data <- list(
    customers    = customers_data,
    inventory    = inventory_data,
    transactions = transactions_with_sku_ref
  )

  paths <- map_join_paths(meta, data)

  expect_equal(nrow(paths), 2)
  expect_true(any(paths$table_from == "transactions" & paths$table_to == "customers"))
  expect_true(any(
    paths$table_from == "transactions" &
      paths$table_to == "inventory" &
      vapply(paths$key_from, identical, logical(1), "product_sku") &
      vapply(paths$key_to,   identical, logical(1), "sku")
  ))
})

test_that("controls completely unnamed joins via threshold parameters", {
  meta <- rbindlist(list(inventory_meta, orders_meta))
  data <- list(inventory = inventory_data, orders = orders_data)

  # Default thresholds (0.75 coverage, 5 distinct) block 2/3-coverage unnamed link
  expect_warning(
    default_paths <- map_join_paths(meta, data),
    "No potential join paths were found."
  )
  expect_equal(nrow(default_paths), 0)

  relaxed_paths <- map_join_paths(
    meta, data,
    allow_unnamed_joins = TRUE,
    min_unmatched_coverage = 0.60,
    min_unmatched_distinct = 2L
  )
  expect_equal(nrow(relaxed_paths), 1)
  expect_equal(relaxed_paths$table_from, "orders")
  expect_equal(relaxed_paths$table_to, "inventory")
  expect_equal(relaxed_paths$key_from[[1]], "customer_reference")
  expect_equal(relaxed_paths$key_to[[1]], "sku")

  # Disabling unnamed joins blocks it regardless of thresholds
  expect_warning(
    strict_paths <- map_join_paths(
      meta, data,
      allow_unnamed_joins = FALSE,
      min_unmatched_coverage = 0.10,
      min_unmatched_distinct = 1L
    ),
    "No potential join paths were found."
  )
  expect_equal(nrow(strict_paths), 0)
})

test_that("suppresses spurious small-integer and PK-to-PK joins", {
  cust_dt  <- data.table(c_custkey = 1:10)
  supp_dt  <- data.table(s_suppkey = 1:6)
  items_dt <- data.table(
    item_id   = 1:20,
    s_suppkey = rep(1:6, length.out = 20),
    qty       = rep(1:5, 4)
  )

  m <- rbindlist(list(
    table_info("cust", "c.csv", "c_custkey", list(list(
      OutcomeName="n", ValueExpression=1,
      AggregationMethods=list(list(AggregatedName="y", AggregationFunction="count", GroupingVariables="c_custkey"))
    ))),
    table_info("supp", "s.csv", "s_suppkey", list(list(
      OutcomeName="n", ValueExpression=1,
      AggregationMethods=list(list(AggregatedName="y", AggregationFunction="count", GroupingVariables="s_suppkey"))
    ))),
    table_info("items", "i.csv", "item_id", list(list(
      OutcomeName="q", ValueExpression=1,
      AggregationMethods=list(list(AggregatedName="y", AggregationFunction="sum", GroupingVariables="s_suppkey"))
    )))
  ))

  paths <- map_join_paths(m, list(cust = cust_dt, supp = supp_dt, items = items_dt))

  expect_equal(nrow(paths), 1)
  expect_equal(paths$table_from, "items")
  expect_equal(paths$table_to, "supp")
  expect_equal(paths$key_from[[1]], "s_suppkey")
  expect_equal(paths$key_to[[1]], "s_suppkey")
})

test_that("function throws errors for invalid input", {
  expect_error(map_join_paths("not a data.table"), "'metadata_dt' must be a data.table.")

  meta <- rbindlist(list(customers_meta))
  expect_error(map_join_paths(meta, data_list = "not a list"), "'data_list' must be a named list of data.tables.")

  unnamed_list <- list(customers_data)
  expect_error(map_join_paths(meta, data_list = unnamed_list), "'data_list' must be a named list of data.tables.")
})
