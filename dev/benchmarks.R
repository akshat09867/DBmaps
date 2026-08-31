library(DBI)
library(RSQLite)
library(data.table)
library(dplyr)
library(microbenchmark)
options(timeout = 600) 

db_url <- "https://github.com/lovasoa/TPCH-sqlite/releases/download/v1.0/TPC-H.db"
db_path <- tempfile(fileext = ".db")
download.file(db_url, db_path, mode = "wb", quiet = TRUE)

con <- dbConnect(SQLite(), db_path)
all_tables <- dbListTables(con)
tcp_data <- lapply(all_tables, function(tbl) {
  dt <- as.data.table(dbReadTable(con, tbl))
  setnames(dt, tolower(names(dt)))
  return(dt)
})
names(tcp_data) <- tolower(all_tables)
tcp <- tcp_data
dbDisconnect(con)

setup_part_benchmark_metadata <- function() {
  part_info <- table_info(
    table_name         = "part",
    source_identifier  = "part", 
    identifier_columns = "p_partkey",
    key_outcome_specs = list()
  )
  
  lineitem_info <- table_info(
    table_name         = "lineitem",
    source_identifier  = "lineitem",
    identifier_columns = c("l_orderkey", "l_partkey"),
    key_outcome_specs  = list(
      list(
        OutcomeName        = "SalesMetrics",
        ValueExpression    = quote(l_extendedprice * (1 - l_discount)),
        AggregationMethods = list(
          list(AggregatedName = "TotalRevenue", AggregationFunction = "sum", GroupingVariables = "l_partkey")
        )
      )
    )
  )

  partsupp_info <- table_info(
    table_name         = "partsupp",
    source_identifier  = "partsupp",
    identifier_columns = c("ps_partkey", "ps_suppkey"),
    key_outcome_specs  = list(
      list(
        OutcomeName        = "SupplyCost",
        ValueExpression    = quote(ps_supplycost),
        AggregationMethods = list(
          list(AggregatedName = "AvgSupplyCost", AggregationFunction = "mean", GroupingVariables = "ps_partkey")
        )
      )
    )
  )
  
  meta <- create_metadata_registry()
  meta <- add_table(meta, part_info)
  meta <- add_table(meta, lineitem_info)
  meta <- add_table(meta, partsupp_info)
  return(meta)
}

run_part_tpch_benchmark <- function(tpch_list = tcp, iterations = 20) {
  
  part     <- tpch_list$part
  lineitem <- tpch_list$lineitem
  partsupp <- tpch_list$partsupp
  meta     <- setup_part_benchmark_metadata()

  selections <- list(
    part     = c("p_partkey", "p_name", "p_brand"),
    lineitem = "TotalRevenue",
    partsupp = "AvgSupplyCost"
  )
  
  planner_start <- Sys.time()
  plan <- create_join_plan(
    base_table  = "part",
    selections  = selections,
    metadata_dt = meta,
    tables_dis  = tpch_list 
  )
  
  generated_code <- if (is.list(plan) && "code" %in% names(plan)) {
    paste(plan$code, collapse = "\n")
  } else if (is.list(plan) && "generated_code" %in% names(plan)) {
    paste(plan$generated_code, collapse = "\n")
  } else {
    paste(plan, collapse = "\n")
  }
  planner_end <- Sys.time()
  planner_overhead_ms <- as.numeric(difftime(planner_end, planner_start, units = "secs")) * 1000
  
  run_dplyr <- function() {
    agg_line <- lineitem %>%
      group_by(l_partkey) %>%
      summarise(TotalRevenue = sum(l_extendedprice * (1 - l_discount), na.rm = TRUE), .groups = "drop")

    agg_ps <- partsupp %>%
      group_by(ps_partkey) %>%
      summarise(AvgSupplyCost = mean(ps_supplycost, na.rm = TRUE), .groups = "drop")

    part %>%
      left_join(agg_line, by = c("p_partkey" = "l_partkey")) %>%
      left_join(agg_ps, by = c("p_partkey" = "ps_partkey")) %>%
      select(p_partkey, p_name, p_brand, TotalRevenue, AvgSupplyCost) %>%
      as.data.table()
  }
  
  run_dt_manual <- function() {
    agg_line <- lineitem[, .(TotalRevenue = sum(l_extendedprice * (1 - l_discount), na.rm = TRUE)), by = .(l_partkey)]
    agg_ps   <- partsupp[, .(AvgSupplyCost = mean(ps_supplycost, na.rm = TRUE)), by = .(ps_partkey)]
    
    m1 <- merge(part, agg_line, by.x = "p_partkey", by.y = "l_partkey", all.x = TRUE)
    m2 <- merge(m1, agg_ps, by.x = "p_partkey", by.y = "ps_partkey", all.x = TRUE)
    m2[, .(p_partkey, p_name, p_brand, TotalRevenue, AvgSupplyCost)]
  }
  
  run_dbmaps <- function() {
    eval(parse(text = generated_code))
  }

  res_dplyr  <- run_dplyr()
  res_dt     <- run_dt_manual()
  res_dbmaps <- run_dbmaps()
  
  setkey(res_dplyr, p_partkey)
  setkey(res_dt, p_partkey)
  setkey(res_dbmaps, p_partkey)
  
  is_equal_dt    <- all.equal(res_dt, res_dbmaps, check.attributes = FALSE)
  is_equal_dplyr <- all.equal(res_dplyr, res_dbmaps, check.attributes = FALSE)
  
  cat("=======================================================\n")
  cat("   200000-ROW TPC-H PART BENCHMARK VALIDATION          \n")
  cat("=======================================================\n")
  cat(sprintf("Planner Compilation Overhead: %.3f ms\n", planner_overhead_ms))
  cat(sprintf("Equivalence Check (dt_manual vs DBmaps): %s\n", isTRUE(is_equal_dt)))
  cat(sprintf("Equivalence Check (dplyr vs DBmaps)    : %s\n", isTRUE(is_equal_dplyr)))
  cat(sprintf("Resulting Output Row Count            : %d\n", nrow(res_dbmaps)))
  cat("-------------------------------------------------------\n")
  cat("Generated DBmaps Code:\n", generated_code, "\n")
  cat("-------------------------------------------------------\n\n")

  bench_res <- microbenchmark(
    dplyr     = run_dplyr(),
    dt_manual = run_dt_manual(),
    dbmaps    = run_dbmaps(),
    times     = iterations,
    unit      = "ms"
  )
  
  print(bench_res)
  
  return(list(
    summary    = summary(bench_res),
    planner_ms = planner_overhead_ms,
    code       = generated_code
  ))
}

results <- run_part_tpch_benchmark(tpch_list = tcp, iterations = 20)