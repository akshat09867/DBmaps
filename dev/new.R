library(DBI)
library(RSQLite)
library(data.table)

# db_url <- "https://github.com/lovasoa/TPCH-sqlite/releases/download/v1.0/TPC-H.db"
# db_path <- "TPC-H.db"
#
# # Use system curl which handles large files robustly
# system(sprintf("curl -L -o %s %s", shQuote(db_path), shQuote(db_url)))
#
# con <- dbConnect(SQLite(), db_path)
# all_tables <- dbListTables(con)
# tcp_data <- lapply(all_tables, function(tbl) {
#   dt <- as.data.table(dbReadTable(con, tbl))
#   setnames(dt, tolower(names(dt)))
#   return(dt)
# })
# names(tcp_data) <- tolower(all_tables)
# tcp <- tcp_data
# dbDisconnect(con)

# customer, lineitem, orders, part, partsupp
# print(tcp)

rds_path <- "tpch_small.rds"

if (file.exists(rds_path)) {
  tcp <- readRDS(rds_path)
} else {
  db_url  <- "https://github.com/lovasoa/TPCH-sqlite/releases/download/v1.0/TPC-H-small.db"
  db_path <- "TPC-H-small.db"

  if (!file.exists(db_path)) {
    system(sprintf("curl -L -o %s %s", shQuote(db_path), shQuote(db_url)))
  }

  con <- dbConnect(SQLite(), db_path)
  all_tables <- dbListTables(con)
  tcp <- lapply(all_tables, function(tbl) {
    dt <- as.data.table(dbReadTable(con, tbl))
    setnames(dt, tolower(names(dt)))
    dt
  })
  names(tcp) <- tolower(all_tables)
  dbDisconnect(con)

  saveRDS(tcp, rds_path)
}

# Define metadata specifications for TPC-H tables

  # 1. Customers (Base Table)
 cus <- table_info(
    table_name = "customer",
    source_identifier = "customer.tbl",
    identifier_columns = c("c_custkey"),
    key_outcome_specs = list(
      list(
        OutcomeName = "CustomerDetails",
        ValueExpression = quote(c_name),
        AggregationMethods = list(list(AggregatedName = "c_name", AggregationFunction = "first", GroupingVariables = "c_custkey"))
      )
    )
  )

  # 2. Nation (Dimension)
 na <- table_info(
    table_name = "nation",
    source_identifier = "nation.tbl",
    identifier_columns = c("n_nationkey"),
    key_outcome_specs = list(
      list(
        OutcomeName = "NationDetails",
        ValueExpression = quote(n_name),
        AggregationMethods = list(list(AggregatedName = "n_name", AggregationFunction = "first", GroupingVariables = "n_nationkey"))
      )
    )
  )

  # 3. Orders (Fact Table)
  or <- table_info(
    table_name = "orders",
    source_identifier = "orders.tbl",
    identifier_columns = c("o_orderkey"),
    key_outcome_specs = list(
      list(
        OutcomeName = "TotalOrderRevenue",
        ValueExpression = quote(o_totalprice),
        AggregationMethods = list(
          list(
            AggregatedName = "TotalRevenue",
            AggregationFunction = "sum",
            GroupingVariables = "o_custkey"
          )
        )
      )
    )
  )

  # 4. Supplier (Dimension)
  su <- table_info(
    table_name = "supplier",
    source_identifier = "supplier.tbl",
    identifier_columns = c("s_suppkey"),
    key_outcome_specs = list(
      list(
        OutcomeName = "SupplierDetails",
        ValueExpression = quote(s_name),
        AggregationMethods = list(list(AggregatedName = "s_name", AggregationFunction = "first", GroupingVariables = "s_nationKey"))
      )
    )
  )

  # 5. Part (Dimension)
  pa <- table_info(
    table_name = "part",
    source_identifier = "part.tbl",
    identifier_columns = c("p_partkey"),
    key_outcome_specs = list(
      list(
        OutcomeName = "PartDetails",
        ValueExpression = quote(p_name),
        AggregationMethods = list(list(AggregatedName = "p_name", AggregationFunction = "first", GroupingVariables = "p_partkey"))
      )
    )
  )

  # 6. PartSupp (Dimension / Bridge)
 pau <-  table_info(
    table_name = "partsupp",
    source_identifier = "partsupp.tbl",
    identifier_columns = c("ps_partkey", "ps_suppkey"),
    key_outcome_specs = list(
      list(
        OutcomeName = "SupplyCostInfo",
        ValueExpression = quote(ps_supplycost),
        AggregationMethods = list(list(AggregatedName = "ps_supplycost", AggregationFunction = "first", GroupingVariables = c("ps_partkey", "ps_suppkey")))
      )
    )
  )

  # 7. Lineitem (Fact Table)
  lin <- table_info(
    table_name = "lineitem",
    source_identifier = "lineitem.tbl",
    identifier_columns = c("l_orderkey", "l_linenumber"),
    key_outcome_specs = list(
      list(
        OutcomeName = "LineItemQty",
        ValueExpression = quote(l_quantity),
        AggregationMethods = list(
          list(
            AggregatedName = "TotalQuantity",
            AggregationFunction = "sum",
            GroupingVariables = "l_orderkey"
          )
        )
      )
    )
  )


meta <- create_metadata_registry()
meta <- add_table(meta, cus)
meta <- add_table(meta, na)
meta <- add_table(meta, pa)
meta <- add_table(meta, su)
meta <- add_table(meta, pau)
meta <- add_table(meta, lin)
meta <- add_table(meta, or)



# Define selections across the TPC-H schema graph
selections <- list(
  customer = c("c_custkey", "c_name"),
  nation    = c("n_name"),
  orders    = c("TotalRevenue"),
  lineitem  = c("TotalQuantity"),
  supplier  = c("s_name"),
  part      = c("p_name")
)

tables_dis <- list(
  customer = as.data.table(tcp$customer),
  nation   = as.data.table(tcp$nation),
  supplier = as.data.table(tcp$supplier),
  lineitem = as.data.table(tcp$lineitem),
  part     = as.data.table(tcp$part),
  partsupp = as.data.table(tcp$partsupp),
  orders   = as.data.table(tcp$orders)
)


join_map <- map_join_paths(meta, tables_dis)
print(join_map)



# Generate the execution plan
plan <- create_join_plan(
  base_table = "customer",
  join_map = explicit_join_map,
  selections = selections,
  metadata_dt = meta,
  tables_dis = tables_dis,
  allow_cartesian = TRUE
)

# View the generated execution steps and code
print(plan)


ex <- execute_join_plan(plan, tables_dis)
print(ex)
