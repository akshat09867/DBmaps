library(data.table)


customers <- data.table(
  cust_code = c("C1", "C2", "C3"),
  region = c("North", "South", "East")
)

products <- data.table(
  prod_id = c("P1", "P2", "P3"),
  category = c("Electronics", "Apparel", "Home")
)

transactions <- data.table(
  cust_code = c("C1", "C1", "C2", "C3"),
  item_code = c("P1", "P2", "P1", "P3"),
  price = c(100, 200, 150, 300),
  quantity = c(2, 1, 3, 1),
  time = c("2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04")
)

views <- data.table(
  prod_id = c("P1", "P1", "P2", "P3", "P3"),
  user_id = c("C1", "C2", "C1", "C2", "C3"),
  timestamp = 1:5
)

library(data.table)

customers_info <- table_info(
  table_name = "customers",
  source_identifier = "customers.csv",
  identifier_columns = c("cust_code"),
  key_outcome_specs = list()
)

products_info <- table_info(
  table_name = "products",
  source_identifier = "products.csv",
  identifier_columns = c("prod_id"),
  key_outcome_specs = list(
    list(
      OutcomeName = "CategoryInfo",
      ValueExpression = quote(category),
      AggregationMethods = list(
        list(
          AggregatedName = "category",
          AggregationFunction = "first", # or unique/max
          GroupingVariables = "prod_id"
        )
      )
    )
  )
)

transactions_info <- table_info(
  table_name = "transactions",
  source_identifier = "transactions.csv",
  identifier_columns = c("cust_code", "item_code", "time"),
  key_outcome_specs = list(
    list(
      OutcomeName = "Revenue",
      ValueExpression = quote(price * quantity),
      AggregationMethods = list(
        list(
          AggregatedName = "RevenueByCustomer",
          AggregationFunction = "sum",
          GroupingVariables = "cust_code"
        ),
        list(
          AggregatedName = "RevenueByProduct",
          AggregationFunction = "sum",
          GroupingVariables = "item_code"
        )
      )
    )
  )
)

views_info <- table_info(
  table_name = "views",
  source_identifier = "views.csv",
  identifier_columns = c("prod_id", "user_id", "timestamp"),
  key_outcome_specs = list(
    list(
      OutcomeName = "ViewCount",
      ValueExpression = 1,
      AggregationMethods = list(
        list(
          AggregatedName = "ViewsByProduct",
          AggregationFunction = "count",
          GroupingVariables = "prod_id"
        ),
        list(
                  AggregatedName = "ViewsByCustomer",
                  AggregationFunction = "count",
                  GroupingVariables = "user_id"
                )
      )
    )
  )
)



tables_dis <- list(
  customers = customers,
  products = products,
  transactions = transactions,
  views = views
)


meta <- create_metadata_registry()
meta <- add_table(meta, customers_info)
meta <- add_table(meta, products_info)
meta <- add_table(meta, transactions_info)
meta <- add_table(meta, views_info)

selections <- list(
  customers = c("cust_code", "region"),
  transactions = c("RevenueByCustomer"),
  products = c("category"),
  views = c("ViewsByCustomer")
)

plan <- create_join_plan(
  base_table = "customers",
  selections = selections,
  metadata_dt = meta,
  tables_dis = tables_dis
)

print(plan)



res1 <- execute_join_plan(plan, tables_dis)
print(res1)


sel2 <- list(
  products = c("prod_id", "category"),
  transactions = "RevenueByProduct"
)

plan2 <- create_join_plan(
  base_table = "products",
  selections=sel2,metadata_dt= meta, tables_dis=tables_dis
)

print(plan2)
