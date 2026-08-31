# products_info <- table_info(
#   table_name = "products",
#   source_identifier = "products.csv",
#   identifier_columns = "product_id",
#   key_outcome_specs = list(
#     list(OutcomeName = "ProductCount", ValueExpression = 1, AggregationMethods = list(
#       list(AggregatedName = "ProductsPerCategory", AggregationFunction = "sum", GroupingVariables = "category")
#     ))
#   )
# )

# transactions_info <- table_info(
#   table_name = "transactions",
#   source_identifier = "transactions.csv",
#   identifier_columns = c("customer_id", "product_id", "time"),
#   key_outcome_specs = list(
#     list(OutcomeName = "Revenue", ValueExpression = quote(price * quantity), AggregationMethods = list(
#       list(AggregatedName = "RevenueByCustomer", AggregationFunction = "sum", GroupingVariables = "customer_id"),
#       list(AggregatedName = "RevenueByProduct", AggregationFunction = "sum", GroupingVariables = "product_id")
#     )),
#     list(OutcomeName = "UnitsSold", ValueExpression = quote(quantity), AggregationMethods = list(
#       list(AggregatedName = "TotalUnitsByCustomer", AggregationFunction = "sum", GroupingVariables = "customer_id")
#     ))
#   )
# )

# views_info <- table_info(
#   table_name = "views",
#   source_identifier = "views.csv",
#   identifier_columns = c("customer_id", "product_id", "time"),
#   key_outcome_specs = list(
#     list(OutcomeName = "ViewCount", ValueExpression = 1, AggregationMethods = list(
#       list(AggregatedName = "ViewsByProduct", AggregationFunction = "count", GroupingVariables = "product_id"),
#       list(AggregatedName = "ViewsByCustomer", AggregationFunction = "count", GroupingVariables = "customer_id")
#     ))
#   )
# )



# # 2. Compile Metadata Registry
# meta <- create_metadata_registry()
# meta <- add_table(meta, products_info)
# meta <- add_table(meta, transactions_info)
# meta <- add_table(meta, views_info)


# print(map_join_paths(meta))

# selections <- list(
# products = c("product_id", "category"),
# transactions = "RevenueByProduct",
# views = "ViewsByProduct"
# )
# # 4. Synthesize execution plan
# plan <- create_join_plan(
# base_table = "products",
# selections = selections,
# metadata_dt = meta
# )
# all_tables <- list(
#   customers = customers,
#   products = products,
#   transactions = transactions,
#   views = views
# )

# transactions[, time := as.POSIXct(time, format = "%Y-%m-%dT%H:%M:%OSZ", tz = "UTC")]
# views[, time := as.POSIXct(time, format = "%Y-%m-%dT%H:%M:%OSZ", tz = "UTC")]

# out <- execute_join_plan(plan, all_tables)
# print(out)



# 1. Define relational and computational metadata

customers_info <- table_info(
  table_name         = "customers",
  source_identifier  = "customers.csv",
  identifier_columns = "CustomerID",
  key_outcome_specs  = list(
    list(
      OutcomeName        = "CustomerCount",
      ValueExpression    = 1,
      AggregationMethods = list(
        list(AggregatedName      = "TotalCustomers",
             AggregationFunction = "count",
             GroupingVariables   = "CustomerID")
      )
    )
  )
)

orders_info <- table_info(
  table_name        = "orders",
  source_identifier = "orders.csv",
  identifier_columns = c("OrderID", "CustomerID"),
  key_outcome_specs = list(
    list(
      OutcomeName        = "OrderCount",
      ValueExpression    = 1,
      AggregationMethods = list(
        list(AggregatedName      = "TotalOrders", 
             AggregationFunction = "count", 
             GroupingVariables   = "CustomerID")
      )
    )
  )
)

order_details_info <- table_info(
  table_name        = "order_details",
  source_identifier = "order_details.csv",
  identifier_columns = c("OrderID", "ProductID"),
  key_outcome_specs = list(
    list(
      OutcomeName        = "LineSpend",
      ValueExpression    = quote(UnitPrice * Quantity),
      AggregationMethods = list(
        list(AggregatedName      = "TotalSpend", 
             AggregationFunction = "sum", 
             GroupingVariables   = "OrderID")
      )
    )
  )
)

# 2. Compile Metadata Registry
meta <- create_metadata_registry()
meta <- add_table(meta, customers_info)
meta <- add_table(meta, orders_info)
meta <- add_table(meta, order_details_info)

# 3. Define target outcomes relative to 'customers' base table
selections <- list(
  customers     = c("CustomerID", "CompanyName"),
  orders        = "TotalOrders",
  order_details = "TotalSpend"
)

# 4. Synthesize execution plan
plan <- create_join_plan(
  base_table  = "customers",
  selections  = selections,
  metadata_dt = meta
)

# 5. Generate and render the Directed Acyclic Graph (DAG)
plot_join_plan(plan)
print(plan)




# users <- data.table(
#   id_user = 1:5,
#   user_name = c("a", "b", "c", "d", "e"),
#   signup_date = as.Date("2026-01-01") + 1:5
# )
# pre <- discover_metadata(list(Users = users))
# print(pre)