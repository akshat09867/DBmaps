#' Create a Plan for Aggregating and Merging Tables
#'
#' @param base_table A character string specifying the main table.
#' @param selections A named list specifying the columns or aggregations to include.
#' @param metadata_dt The master metadata data.table.
#' @param join_map An optional "Join Map" data.table produced by `map_join_paths()`.
#'   If `NULL` (the default), the map will be generated automatically from the metadata.
#' @param tables_dis An optional named list of data.tables used for data-driven (inferred) join discovery.
#' @return A data.table representing the ordered plan steps.
#' @importFrom data.table is.data.table rbindlist data.table
#' @export
create_join_plan <- function(base_table, selections, metadata_dt, join_map = NULL, tables_dis = NULL) {
  
  if (!is.character(base_table) || length(base_table) != 1) stop("'base_table' must be a single character string.")
  if (!is.list(selections) || is.null(names(selections))) stop("'selections' must be a named list.")
  if (!data.table::is.data.table(metadata_dt)) stop("'metadata_dt' must be a data.table.")
  
  if (is.null(join_map)) {
    join_map <- map_join_paths(metadata_dt, tables_dis)
  }
  
  if (!data.table::is.data.table(join_map)) stop("'join_map' must be a data.table.")
  
  internal_plan <- list(
    aggregations = list(),
    merges = list(),
    final_cols = list()
  )
  
  target_tables <- names(selections)
  internal_plan$final_cols[[base_table]] <- selections[[base_table]]
  
  for (tbl_name in setdiff(target_tables, base_table)) {
    path_to_base <- join_map[
      (table_from == tbl_name & table_to == base_table) | 
      (table_from == base_table & table_to == tbl_name)
    ]
    
    if (nrow(path_to_base) == 0) {
      warning("No direct path found from '", tbl_name, "' to '", base_table, "'. Skipping this table.")
      next
    }
    
    path <- path_to_base[1, ]
    if (path$table_from == tbl_name) {
      key_from <- path$key_from[[1]]
      key_to   <- path$key_to[[1]]
    } else {
      key_from <- path$key_to[[1]]
      key_to   <- path$key_from[[1]]
    }
    
    selected_aggs <- selections[[tbl_name]]
    
    agg_col <- if ("aggregated_name" %in% names(metadata_dt)) "aggregated_name" else "variable_name"
    agg_metadata <- metadata_dt[table_name == tbl_name & get(agg_col) %in% selected_aggs]
    
    found_match <- FALSE
    if (nrow(agg_metadata) > 0) {
      for (m_idx in seq_len(nrow(agg_metadata))) {
        g_var <- agg_metadata$grouping_variable[[m_idx]]
        if (is.list(g_var)) g_var <- g_var[[1]]
        
        if (isTRUE(all.equal(sort(g_var), sort(key_from)))) {
          found_match <- TRUE
          break
        }
      }
    }
    
    if (!found_match) {
      stop(sprintf(
        "No aggregation found for table '%s' matching join key: %s",
        tbl_name, paste(key_from, collapse = ", ")
      ))
    }
    
    agg_codes <- generate_aggregation_code(tbl_name, agg_metadata, inferred_join_keys = key_from)
    agg_code <- agg_codes[[1]]
    
    agg_table_name <- paste0("agg_", tbl_name)
    agg_code_with_assignment <- paste0(agg_table_name, " <- ", agg_code)
    
    internal_plan$aggregations[[agg_table_name]] <- list(
      source_table = tbl_name,
      new_name = agg_table_name,
      code = agg_code_with_assignment  
    )
    
    internal_plan$merges[[agg_table_name]] <- list(
      left_table = base_table,
      right_table = agg_table_name,
      by_x = key_to,
      by_y = key_from
    )
    
    out_cols <- agg_metadata[[agg_col]]
    internal_plan$final_cols[[agg_table_name]] <- out_cols
  }
  
  flat_plan_steps <- list()
  step_counter <- 1
  
  for (agg_step in internal_plan$aggregations) {
    flat_plan_steps[[step_counter]] <- data.table::data.table(
      step = step_counter,
      operation = "AGGREGATE",
      target = agg_step$new_name,
      details = paste("Aggregate", sQuote(agg_step$source_table)),
      code = agg_step$code  
    )
    step_counter <- step_counter + 1
  }
  
  left_tbl <- base_table
  for (merge_step in internal_plan$merges) {
    right_tbl <- merge_step$right_table
    target_tbl <- paste0("merged_step_", step_counter)
    
    if (identical(unname(merge_step$by_x), unname(merge_step$by_y))) {
      by_cols_str <- paste0("c('", paste(merge_step$by_x, collapse = "','"), "')")
      merge_code <- sprintf("%s <- merge(x = %s, y = %s, by = %s, all.x = TRUE)",
                            target_tbl, left_tbl, right_tbl, by_cols_str)
    } else {
      by_x_str <- paste0("c('", paste(merge_step$by_x, collapse = "','"), "')")
      by_y_str <- paste0("c('", paste(merge_step$by_y, collapse = "','"), "')")
      merge_code <- sprintf("%s <- merge(x = %s, y = %s, by.x = %s, by.y = %s, all.x = TRUE)",
                            target_tbl, left_tbl, right_tbl, by_x_str, by_y_str)
    }
    
    flat_plan_steps[[step_counter]] <- data.table::data.table(
      step = step_counter,
      operation = "MERGE",
      target = target_tbl,
      details = paste("Merge", sQuote(left_tbl), "with", sQuote(right_tbl)),
      code = merge_code
    )
    left_tbl <- target_tbl
    step_counter <- step_counter + 1
  }
  
  final_cols_vec <- unlist(unique(internal_plan$final_cols, use.names = FALSE))
  final_cols_str <- paste0("c('", paste(final_cols_vec, collapse = "','"), "')")
  
  select_code <- sprintf("final_data <- %s[, .SD, .SDcols = %s]",
                         left_tbl, final_cols_str)
  
  flat_plan_steps[[step_counter]] <- data.table::data.table(
    step = step_counter,
    operation = "SELECT",
    target = "final_data",
    details = "Select final columns",
    code = select_code
  )
  
  if (length(flat_plan_steps) == 0) return(data.table::data.table())
  
  return(data.table::rbindlist(flat_plan_steps))
}