library(data.table)

# path_customers <- system.file("extdata", "customers.csv", package = "DBmaps")
# path_products <- system.file("extdata", "products.csv", package = "DBmaps")
# path_transactions <- system.file("extdata", "transactions.csv", package = "DBmaps")
# path_views <- system.file("extdata", "views.csv", package = "DBmaps")


# customers <- fread(path_customers)
# products <- fread(path_products)
# transactions <- fread(path_transactions)
# views <- fread(path_views)

transactions[, time := as.POSIXct(time, format = "%Y-%m-%dT%H:%M:%OSZ", tz = "UTC")]
views[, time := as.POSIXct(time, format = "%Y-%m-%dT%H:%M:%OSZ", tz = "UTC")]

cat("--- All 4 Raw Data Tables Loaded Successfully ---\n\n")

customers_info <- table_info(
  table_name = "customers",
  source_identifier = "customers.csv",
  identifier_columns = "customer_id",
  key_outcome_specs = list(
    list(OutcomeName = "CustomerCount", ValueExpression = 1, AggregationMethods = list(
      list(AggregatedName = "CountByRegion", AggregationFunction = "sum", GroupingVariables = "region")
    ))
  )
)

products_info <- table_info(
  table_name = "products",
  source_identifier = "products.csv",
  identifier_columns = "product_id",
  key_outcome_specs = list(
    list(OutcomeName = "ProductCount", ValueExpression = 1, AggregationMethods = list(
      list(AggregatedName = "ProductsPerCategory", AggregationFunction = "sum", GroupingVariables = "category")
    ))
  )
)

transactions_info <- table_info(
  table_name = "transactions",
  source_identifier = "transactions.csv",
  identifier_columns = c("customer_id", "product_id", "time"),
  key_outcome_specs = list(
    list(OutcomeName = "Revenue", ValueExpression = quote(price * quantity), AggregationMethods = list(
      list(AggregatedName = "RevenueByCustomer", AggregationFunction = "sum", GroupingVariables = "customer_id"),
      list(AggregatedName = "RevenueByProduct", AggregationFunction = "sum", GroupingVariables = "product_id")
    )),
    list(OutcomeName = "UnitsSold", ValueExpression = quote(quantity), AggregationMethods = list(
      list(AggregatedName = "TotalUnitsByCustomer", AggregationFunction = "sum", GroupingVariables = "customer_id")
    ))
  )
)

views_info <- table_info(
  table_name = "views",
  source_identifier = "views.csv",
  identifier_columns = c("customer_id", "product_id", "time"),
  key_outcome_specs = list(
    list(OutcomeName = "ViewCount", ValueExpression = 1, AggregationMethods = list(
      list(AggregatedName = "ViewsByProduct", AggregationFunction = "count", GroupingVariables = "product_id"),
      list(AggregatedName = "ViewsByCustomer", AggregationFunction = "count", GroupingVariables = "customer_id")
    ))
  )
)

meta <- create_metadata_registry()
meta <- add_table(meta, customers_info)
meta <- add_table(meta, products_info)
meta <- add_table(meta, transactions_info)
meta <- add_table(meta, views_info)
print(meta)
all_tables <- list(
  customers = customers,
  products = products,
  transactions = transactions,
  views = views
)

# paths <- map_join_paths(meta, all_tables)
# print(paths)
plan <- create_join_plan(
  "products",
  selections = list(
    products = c("product_id", "category"),
    transactions = "RevenueByProduct",
    views = "ViewsByProduct"
  ),
  metadata_dt = meta,
  join_map = paths
)
# print(plan)
visualize <- plot_join_plan(plan)
# print(visualize)
final_dt <- execute_join_plan(plan, all_tables)
print(final_dt)

library(DBI)
library(RSQLite)
library(data.table)

# 1. Correct live path to the SQLite binary
# db_url <- "https://github.com/jpwhite3/northwind-SQLite3/raw/main/dist/northwind.db"
# db_url <- "https://github.com/lerocha/chinook-database/raw/master/ChinookDatabase/DataSources/Chinook_Sqlite.sqlite"
# db_url <- "https://github.com/lovasoa/TPCH-sqlite/releases/download/v1.0/TPC-H-small.db"
# db_path <- tempfile(fileext = ".db")
# download.file(db_url, db_path, mode = "wb", quiet = TRUE)

# # 2. Extract live data structures
# con <- dbConnect(SQLite(), db_path)
# all_tables <- dbListTables(con)

# tcp_data <- lapply(all_tables, function(tbl) {
#   as.data.table(dbReadTable(con, tbl))
# })
# names(tcp_data) <- all_tables
# tcp <- tcp_data
# chinook_data <- lapply(all_tables, function(tbl) {
#   as.data.table(dbReadTable(con, tbl))
# })
# tpch_data <- lapply(all_tables, function(tbl) {
#   as.data.table(dbReadTable(con, tbl))
# })
# names(tpch_data) <- all_tables
# dbDisconnect(con)

# # Print available tables to verify exact name layout
# message("Tables successfully ingested from Northwind: ")
# chinook_list <- chinook_data
# print(head(nw))

# library(DBI); library(RSQLite); library(data.table); library(nycflights13)

# # build once (skip if the file is already populated)
# con <- dbConnect(RSQLite::SQLite(), "nycflights13.sqlite")
# if (length(dbListTables(con)) == 0) {
#   for (tbl in c("flights","airlines","airports","planes","weather")) {
#     dbWriteTable(con, tbl, get(tbl))
#   }
# }

# # read back
# all_tables <- dbListTables(con)
# f <- lapply(all_tables, function(tbl) as.data.table(dbReadTable(con, tbl)))
# names(f) <- all_tables
# dbDisconnect(con)


# # --- Table 1: Customers Meta ---
# customers_info <- table_info(
#   table_name = "Customers",
#   source_identifier = "Customers_table",
#   identifier_columns = "CustomerID",
#   key_outcome_specs = list(
#     list(
#       OutcomeName = "MarketDemographics",
#       ValueExpression = quote(1),
#       AggregationMethods = list(
#         list(AggregatedName = "CountByRegion", AggregationFunction = "sum", GroupingVariables = "Region"),
#         list(AggregatedName = "CountByCountry", AggregationFunction = "sum", GroupingVariables = "Country")
#       )
#     )
#   )
# )

# # --- Table 2: Employees Meta (Contains the BLOB column 'Photo' and self-joining 'ReportsTo') ---
# employees_info <- table_info(
#   table_name = "Employees",
#   source_identifier = "Employees_table",
#   identifier_columns = "EmployeeID",
#   key_outcome_specs = list(
#     list(
#       OutcomeName = "StaffStructure",
#       ValueExpression = quote(1),
#       AggregationMethods = list(
#         list(AggregatedName = "StaffCountByReportsTo", AggregationFunction = "sum", GroupingVariables = "ReportsTo"),
#         list(AggregatedName = "StaffByTitle", AggregationFunction = "sum", GroupingVariables = "Title")
#       )
#     )
#   )
# )

# # --- Table 3: Orders Meta (The Central Foreign Key Hub) ---
# orders_info <- table_info(
#   table_name = "Orders",
#   source_identifier = "Orders_table",
#   identifier_columns = "OrderID",
#   key_outcome_specs = list(
#     list(
#       OutcomeName = "LogisticsMetrics",
#       ValueExpression = quote(Freight),
#       AggregationMethods = list(
#         list(AggregatedName = "FreightCostByCustomer", AggregationFunction = "sum", GroupingVariables = "CustomerID"),
#         list(AggregatedName = "FreightCostByEmployee", AggregationFunction = "sum", GroupingVariables = "EmployeeID"),
#         list(AggregatedName = "FreightByShipCity", AggregationFunction = "sum", GroupingVariables = "ShipCity")
#       )
#     )
#   )
# )

# # --- Table 4: Order Details Meta (Handles Composite Evaluation & Arithmetic Quotes) ---
# order_details_info <- table_info(
#   table_name = "Order Details",
#   source_identifier = "OrderDetails_table",
#   identifier_columns = "OrderID", # Evaluating OrderID relationship patterns
#   key_outcome_specs = list(
#     list(
#       OutcomeName = "NetRevenue",
#       ValueExpression = quote(UnitPrice * Quantity * (1 - Discount)),
#       AggregationMethods = list(
#         list(AggregatedName = "RevenueByOrder", AggregationFunction = "sum", GroupingVariables = "OrderID"),
#         list(AggregatedName = "RevenueByProduct", AggregationFunction = "sum", GroupingVariables = "ProductID")
#       )
#     )
#   )
# )

# # Combine into master evaluation registry
# challenging_registry <- rbindlist(list(customers_info, employees_info, orders_info, order_details_info))


# # Execute path discovery map with updated guards active
# message("Running path mapping over live data indices...")

# discovered_map <- map_join_paths(
#   metadata_dt = challenging_registry,
#   data_list = northwind_data
# )

# message("Success! Processing finished completely without triggering segfaults.")
# print(discovered_map)


# test1 <- discover_metadata(list(
#   customers = customers,
#   products = products,
#   transactions = transactions,
#   views = views
# ), tau = 0.29)
# print(test1)


# test1_registry <- discover_metadata(list(Categories = nw$Categories, Products = nw$Products))
# # Look at the output: Products will likely have no grouping variables linked to Categories

# print(map_join_paths(test1_registry))


# test2_registry <- discover_metadata(list(Shippers = nw$Shippers, Orders = nw$Orders),tau=0.01 ,alias_map = list(shipvia = "shipperID"))
# # ShipVia is completely ignored despite the tau drop
# print(test2_registry)


# departments <- data.table(did = 1:3, name = c("HR", "IT", "Sales"))
# employees <- data.table(emp_id = 1:5, dept_did = c(1, 2, 2, 3, 1))

# test3_registry <- discover_metadata(list(departments = departments, employees = employees))
# print(test3_registry)
# # dept_did will fail to link to did


# test4a_registry <- discover_metadata(list(Employees = nw$Employees))
# print(test4a_registry)
# # Fails to find the self-link for ReportsTo

# emp_renamed <- copy(nw$Employees)
# setnames(emp_renamed, "ReportsTo", "ReportsTo_EmployeeID") # Force the suffix match
# test4b_registry <- discover_metadata(list(Employees = emp_renamed))
# print(test4b_registry)
# # It should now successfully discover the self-join!



# # amount_paid ends in "aid", is_valid ends in "lid", invoice_void ends in "oid"
# payments <- data.table(
#   transaction_id = 1:5,
#   amount_paid = c(15.50, 42.00, 10.99, 99.99, 5.00), # All unique values!
#   is_valid = c(1, 2, 3, 4, 5),                       # All unique values!
#   invoice_void = c(101, 102, 103, 104, 105)          # All unique values!
# )

# test_A <- discover_metadata(list(Payments = payments))

# # WHAT TO LOOK FOR:
# # Check `test_A` to see which column was selected as the Primary Key (identifier_columns).
# # If the regex is flawed, it might pick `amount_paid`, `is_valid`, or `invoice_void` 
# # instead of (or alongside) `transaction_id`.
# print(test_A)


# # A tiny lookup table with currently only one active row
# tax_rates <- data.table(
#   tax_id = 1, 
#   tax_name = "Standard", 
#   rate = 0.05
# )

# # A fact table referencing it
# sales <- data.table(
#   sale_id = 1:4, 
#   tax_id = c(1, 1, 1, 1), 
#   amount = c(100, 200, 150, 300)
# )

# test_B <- discover_metadata(list(TaxRates = tax_rates, Sales = sales))
# print(test_B)


# order_details <- data.table(
#   order_id = c(1, 1, 2, 2, 3),
#   product_id = c(10, 20, 10, 30, 20),
#   quantity = c(2, 5, 1, 1, 10)
# )

# test_C <- discover_metadata(list(OrderDetails = order_details))
# print(test_C)

# users <- data.table(
#   id_user = 1:5,
#   username = c("alice", "bob", "charlie", "david", "eve"),
#   signup_date = as.Date("2026-01-01") + 1:5
# )

# test_D <- discover_metadata(list(Users = users))
# print(test_D)


# categories_info <- table_info(
#   table_name        = "Categories",
#   source_identifier = "categories",
#   identifier_columns = c("CategoryID"),
#   key_outcome_specs = list(
#     list(
#       OutcomeName        = "CategoryCount",
#       ValueExpression    = 1,
#       AggregationMethods = list(
#         list(
#           AggregatedName      = "TotalCategories",
#           AggregationFunction = "count",
#           GroupingVariables   = "CategoryID"
#         )
#       )
#     )
#   )
# )

# # Products Intermediate Table
# products_info <- table_info(
#   table_name        = "Products",
#   source_identifier = "products",
#   identifier_columns = c("ProductID", "CategoryID"),
#   key_outcome_specs = list(
#     list(
#       OutcomeName        = "ProductCount",
#       ValueExpression    = 1,
#       AggregationMethods = list(
#         list(
#           AggregatedName      = "TotalProducts",
#           AggregationFunction = "count",
#           GroupingVariables   = "CategoryID"
#         )
#       )
#     )
#   )
# )

# # Order Details Fact/Line-Item Table
# order_details_info <- table_info(
#   table_name        = "Order_Details",
#   source_identifier = "order_details",
#   identifier_columns = c("OrderID", "ProductID"),
#   key_outcome_specs = list(
#     list(
#       OutcomeName        = "Revenue",
#       ValueExpression    = quote(UnitPrice * Quantity * (1 - Discount)),
#       AggregationMethods = list(
#         list(
#           AggregatedName      = "TotalProductRevenue",
#           AggregationFunction = "sum",
#           GroupingVariables   = "ProductID"
#         )
#       )
#     )
#   )
# )

# nw_meta <- create_metadata_registry()
# nw_meta <- add_table(nw_meta, categories_info)
# nw_meta <- add_table(nw_meta, products_info)
# nw_meta <- add_table(nw_meta, order_details_info)


# nw_selections <- list(
#   Categories    = c("CategoryID", "CategoryName"),
#   Products      = "TotalProducts",
#   Order_Details = "TotalCategoryRevenue"
# )

# # Generate join plan (using all_tables instead of table_dis)
# nw_dt <- lapply(nw, as.data.table)
#   tables_dis  = list(
#     Categories    = nw_dt$Categories,
#     Products      = nw_dt$Products,
#     Order_Details = nw_dt$`Order Details`
#   )
# # Generate join plan using the converted data.tables
# nw_plan <- create_join_plan(
#   base_table  = "Categories",
#   selections  = nw_selections,
#   metadata_dt = nw_meta)

# # # Output synthesized execution manifest
# # print(nw_plan)
# out <- execute_join_plan(nw_plan, tables_dis)
# print(out)

# plot <- plot_join_plan(nw_plan)
# print(plot)

flights_info <- table_info(
  table_name        = "flights",
  source_identifier = "flights",
  identifier_columns = c("year", "month", "day", "flight", "carrier"),
  key_outcome_specs = list(
    list(
      OutcomeName        = "FlightCount",
      ValueExpression    = 1,
      AggregationMethods = list(
        list(AggregatedName = "TotalDepartures", AggregationFunction = "count", GroupingVariables = "origin")
      )
    ),
    list(
      OutcomeName        = "DepDelay",
      ValueExpression    = quote(dep_delay),
      AggregationMethods = list(
        list(AggregatedName = "MeanDepDelay", AggregationFunction = "mean", GroupingVariables = "origin")
      )
    )
  )
)

weather_info <- table_info(
  table_name = "weather",
  source_identifier = "weather",
  identifier_columns = c("origin", "year", "month", "day", "hour"),
  key_outcome_specs = list(
    list(
    OutcomeName = "WinSpeed",
    ValueExpression = quote(wind_speed),
    AggregationMethods = list(
      list(AggregatedName = "MedWindSpeed", AggregationFunction = "median", GroupingVariables = "origin")
    ))
  )
)


# 2. Compile Metadata Registry
flights_meta <- create_metadata_registry()
flights_meta <- add_table(flights_meta, flights_info)
flights_meta <- add_table(flights_meta, weather_info)

#   tables_dis  = list(
#     airports = as.data.table(f$airports),
#     flights  = as.data.table(f$flights),
#     weather = as.data.table(f$weather)
#   )

#   fligh_map <- map_join_paths(flights_meta, tables_dis)
# # 3. Define target selection list relative to 'airports'
# flights_selections <- list(
#   airports = c("faa", "name"),
#   flights  = c("TotalDepartures", "MeanDepDelay"),
#   weather = "MedWindSpeed"

# )

# # 4. Synthesize execution plan using data-driven key inference
# flights_plan <- create_join_plan(
#   base_table  = "airports",
#   selections  = flights_selections,
#   metadata_dt = flights_meta,
#   tables_dis  = tables_dis
# )

# out <- execute_join_plan(flights_plan, tables_dis)


# print(out)



# print(out[!is.na(MedWindSpeed)])