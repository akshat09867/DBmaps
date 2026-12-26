#' Create a Plan for Aggregating and Merging Tables
#'
#' Computes shortest join paths from `base_table` using table-size costs and
#' metadata grain overrides, then generates an ordered sequence of `data.table`
#' aggregation, bridge, merge, and selection steps that preserve the grain of
#' `base_table`.
#'
#' @param base_table A single character string specifying the main (base) table
#'   defining the row grain of the final output.
#' @param selections A named list mapping table names to character vectors of
#'   raw columns or aggregated metric names to include in the output.
#' @param metadata_dt A `data.table` containing the master metadata.
#' @param join_map An optional "Join Map" `data.table` produced by
#'   `map_join_paths()`. If `NULL` (the default), the map is generated
#'   automatically from `metadata_dt` and `tables_dis`.
#' @param tables_dis An optional named list of `data.table` objects used for
#'   data-driven join discovery, row-count cost estimation, and raw-column
#'   detection. Defaults to `NULL`.
#' @param allow_cartesian Logical; if `FALSE` (the default), skips targets that
#'   are both intermediate and terminal when they cannot be safely aggregated
#'   without losing downstream keys. If `TRUE`, allows cartesian merges (passing
#'   `allow.cartesian = TRUE` to `merge()`) or pre-aggregates derived metrics and
#'   bridges downstream keys from the raw table.
#' @return A `data.table` representing the ordered plan steps with columns:
#'   `step`, `operation`, `target`, `details`, and `code`.
#' @importFrom data.table is.data.table rbindlist data.table
#' @export

create_join_plan <- function(base_table, selections, metadata_dt, join_map = NULL,
                             tables_dis = NULL, allow_cartesian = FALSE) {

  if (!is.character(base_table) || length(base_table) != 1)
    stop("'base_table' must be a single character string.")
  if (!is.list(selections) || is.null(names(selections)))
    stop("'selections' must be a named list.")
  if (!data.table::is.data.table(metadata_dt))
    stop("'metadata_dt' must be a data.table.")

  `%||%` <- function(a, b) if (is.null(a) || length(a) == 0) b else a

  if (is.null(join_map)) join_map <- map_join_paths(metadata_dt, tables_dis)
  if (!data.table::is.data.table(join_map))
    stop("'join_map' must be a data.table.")

  supported_aggs <- c("first", "last", "sum", "mean", "median", "min", "max",
                      "count", "n", "n_distinct", "unique", "paste_unique", "none")
  if ("aggregation_function" %in% names(metadata_dt)) {
    used <- unique(tolower(trimws(as.character(stats::na.omit(metadata_dt$aggregation_function)))))
    bad  <- setdiff(used, supported_aggs)
    if (length(bad) > 0)
      stop("Unsupported aggregation(s): ", paste(bad, collapse = ", "))
  }

  agg_col_name <- if ("aggregated_name" %in% names(metadata_dt)) "aggregated_name"
                  else if ("variable_name" %in% names(metadata_dt)) "variable_name"
                  else stop("Metadata needs 'aggregated_name' or 'variable_name'.")

  table_costs <- Cost(metadata_dt, tables_dis)
  graph_list  <- list()
  for (i in seq_len(nrow(join_map))) {
    f <- join_map$table_from[i]; t <- join_map$table_to[i]
    cf <- table_costs[table_name == f, cost_norm]; if (length(cf) == 0) cf <- 1
    ct <- table_costs[table_name == t, cost_norm]; if (length(ct) == 0) ct <- 1
    graph_list[[f]] <- c(graph_list[[f]], list(list(first = ct, second = t)))
    graph_list[[t]] <- c(graph_list[[t]], list(list(first = cf, second = f)))
  }
  dijkstra_result <- Dijisktra(graph_list, base_table)

  can_reparent_safely <- function(child, new_parent) {
    if (is.null(new_parent) || is.na(new_parent) || !nzchar(new_parent)) return(FALSE)
    if (child == base_table || child == new_parent) return(FALSE)
    curr <- new_parent
    seen <- character(0)
    while (!is.na(curr) && nzchar(curr)) {
      if (curr == child) return(FALSE)
      if (curr == base_table) return(TRUE)
      if (curr %in% seen) return(FALSE)
      seen <- c(seen, curr)
      curr <- dijkstra_result$parent[curr]
      if (length(curr) == 0) return(FALSE)
    }
    FALSE
  }

  gv_col <- if ("grouping_variable" %in% names(metadata_dt)) "grouping_variable"
            else if ("grouping_variables" %in% names(metadata_dt)) "grouping_variables"
            else NULL

  if (!is.null(gv_col) && nrow(join_map) > 0) {
    override_applied <- FALSE
    all_meta_tables <- unique(metadata_dt$table_name)
    for (tbl in setdiff(all_meta_tables, base_table)) {
      if (is.na(dijkstra_result$dist[tbl]) || is.infinite(dijkstra_result$dist[tbl])) next
      tbl_rows <- metadata_dt[table_name == tbl]

      if (tbl %in% names(selections) && length(selections[[tbl]]) > 0) {
        sel_rows <- tbl_rows[get(agg_col_name) %in% selections[[tbl]]]
        if (nrow(sel_rows) > 0) tbl_rows <- sel_rows
      }

      gvs <- unique(lapply(tbl_rows[[gv_col]], function(x) unlist(x)))
      gvs <- Filter(function(x) length(x) > 0 && !all(is.na(x)), gvs)
      if (length(gvs) != 1) next
      gv <- gvs[[1]]

      curr_p <- dijkstra_result$parent[tbl]
      already_matches <- FALSE
      if (!is.na(curr_p)) {
        cur_edges <- join_map[
          (table_from == tbl & table_to == curr_p) |
          (table_from == curr_p & table_to == tbl)
        ]
        for (j in seq_len(nrow(cur_edges))) {
          kf <- unlist(cur_edges$key_from[[j]])
          kt <- unlist(cur_edges$key_to[[j]])
          own_k <- if (cur_edges$table_from[j] == tbl) kf else kt
          if (all(gv %in% own_k) || any(c(kf, kt) %in% gv)) {
            already_matches <- TRUE
            break
          }
        }
      }
      if (already_matches) next

      for (j in seq_len(nrow(join_map))) {
        kf <- unlist(join_map$key_from[[j]])
        kt <- unlist(join_map$key_to[[j]])
        pp <- NULL
        if (join_map$table_from[j] == tbl && (all(gv %in% kf) || any(kt %in% gv)))
          pp <- join_map$table_to[j]
        else if (join_map$table_to[j] == tbl && (all(gv %in% kt) || any(kf %in% gv)))
          pp <- join_map$table_from[j]

        if (!is.null(pp) && pp != base_table && can_reparent_safely(tbl, pp)) {
          dijkstra_result$parent[tbl] <- pp
          override_applied <- TRUE
          break
        }
      }
    }

    if (override_applied) {
      for (node in names(dijkstra_result$dist)) {
        if (node == base_table) {
          dijkstra_result$dist[node] <- 0
        } else {
          curr <- node
          total_d <- 0
          seen <- character(0)
          reached_base <- FALSE
          while (!is.na(curr) && nzchar(curr)) {
            if (curr == base_table) { reached_base <- TRUE; break }
            if (curr %in% seen) break
            seen <- c(seen, curr)
            c_node <- table_costs[table_name == curr, cost_norm]
            if (length(c_node) == 0) c_node <- 1
            total_d <- total_d + c_node
            curr <- dijkstra_result$parent[curr]
            if (length(curr) == 0) break
          }
          dijkstra_result$dist[node] <- if (reached_base) total_d else Inf
        }
      }
    }
  }

  fmt_cols <- function(cols) {
    if (length(cols) == 1) sprintf("'%s'", cols)
    else sprintf("c(%s)", paste(sprintf("'%s'", cols), collapse = ", "))
  }

  aggregation_expr <- function(col, fn) {
    fn <- tolower(trimws(as.character(fn)))
    switch(fn,
      "first"        = sprintf("data.table::first(%s)", col),
      "last"         = sprintf("data.table::last(%s)", col),
      "sum"          = sprintf("sum(%s, na.rm = TRUE)", col),
      "mean"         = sprintf("mean(%s, na.rm = TRUE)", col),
      "median"       = sprintf("stats::median(%s, na.rm = TRUE)", col),
      "min"          = sprintf("min(%s, na.rm = TRUE)", col),
      "max"          = sprintf("max(%s, na.rm = TRUE)", col),
      "count"        = ".N",
      "n"            = ".N",
      "n_distinct"   = sprintf("data.table::uniqueN(%s)", col),
      "paste_unique" = sprintf("paste(sort(unique(%s[!is.na(%s)])), collapse = ', ')", col, col),
      "unique"       = sprintf("data.table::first(%s)", col),
      "none"         = sprintf("data.table::first(%s)", col),
      sprintf("data.table::first(%s)", col)
    )
  }

  source_col_of <- function(m, col) {
    if (nrow(m) == 0) return(col)
    if ("variable_name" %in% names(m) && !is.na(m$variable_name[1]) &&
        nzchar(m$variable_name[1]))
      return(m$variable_name[1])
    if ("value_expression" %in% names(m)) {
      raw_val <- m$value_expression[[1]]
      if (is.character(raw_val)) {
        if (length(raw_val) == 1 && !is.na(raw_val) && nzchar(raw_val)) return(raw_val)
      } else if (!is.null(raw_val)) {
        v <- tryCatch(paste(deparse(raw_val), collapse = " "), error = function(e) NA_character_)
        if (length(v) == 1 && !is.na(v) && nzchar(v)) return(v)
      }
    }
    col
  }

  terminal_agg_body <- function(tbl, cols, join_key, extra_keys = character(0)) {
    meta <- metadata_dt[table_name == tbl]
    cols_in_j <- setdiff(unique(cols), join_key)
    exprs <- character(0)

    for (col in cols_in_j) {
      if (nrow(meta) == 0) {
        exprs <- c(exprs, sprintf("%s = data.table::first(%s)", col, col))
        next
      }
      m <- meta[get(agg_col_name) == col]
      if (nrow(m) > 0 && "aggregation_function" %in% names(m) &&
          !is.na(m$aggregation_function[1])) {
        src <- source_col_of(m, col)
        exprs <- c(exprs, sprintf("%s = %s", col, aggregation_expr(src, m$aggregation_function[1])))
      } else {
        exprs <- c(exprs, sprintf("%s = data.table::first(%s)", col, col))
      }
    }

    extra_keep <- setdiff(unique(extra_keys), c(join_key, cols_in_j))
    for (ek in extra_keep) {
      exprs <- c(exprs, sprintf("%s = data.table::first(%s)", ek, ek))
    }

    if (length(exprs) == 0) {
      return(sprintf("unique(%s[, .(%s)])", tbl, paste(join_key, collapse = ", ")))
    }
    sprintf("%s[, .(%s), by = .(%s)]",
            tbl, paste(exprs, collapse = ", "), paste(join_key, collapse = ", "))
  }

  reconstruct_path <- function(tbl_name) {
    current <- tbl_name
    edges <- list()
    visited <- character(0)
    while (TRUE) {
      parent <- dijkstra_result$parent[current]
      if (is.null(parent) || length(parent) == 0 || is.na(parent) || parent == "") break
      if (parent %in% visited) break
      visited <- c(visited, current)

      edge <- join_map[
        (table_from == parent & table_to == current) |
        (table_from == current & table_to == parent)
      ]
      if (nrow(edge) == 0) break
      e <- edge[1, ]
      if (e$table_from == parent) {
        k_from <- unlist(e$key_from[[1]]); k_to <- unlist(e$key_to[[1]])
      } else {
        k_from <- unlist(e$key_to[[1]]);   k_to <- unlist(e$key_from[[1]])
      }
      if (length(k_from) > 1 && setequal(k_from, k_to)) {
        k_from <- sort(k_from)
        k_to   <- sort(k_to)
      }
      edges[[length(edges) + 1]] <- list(
        left = parent, right = current, by_left = k_from, by_right = k_to
      )
      current <- parent
    }
    edges
  }

  all_targets      <- names(selections)
  non_base_targets <- setdiff(all_targets, base_table)

  unknown_targets <- non_base_targets[is.na(dijkstra_result$dist[non_base_targets])]
  if (length(unknown_targets) > 0) {
    warning("Target table(s) not found in join graph: ", paste(unknown_targets, collapse = ", "))
  }

  non_base_targets <- non_base_targets[!is.na(dijkstra_result$dist[non_base_targets])]
  if (length(non_base_targets) > 0)
    non_base_targets <- non_base_targets[order(dijkstra_result$dist[non_base_targets])]

  target_forward_edges <- stats::setNames(
    lapply(non_base_targets, function(t) rev(reconstruct_path(t))),
    non_base_targets
  )
  target_paths <- stats::setNames(
    lapply(target_forward_edges, function(edges) {
      if (length(edges) == 0) return(character(0))
      unique(unlist(lapply(edges, function(e) c(e$left, e$right))))
    }),
    non_base_targets
  )

  downstream_targets <- function(tbl) {
    tgts <- names(target_paths)
    tgts[vapply(tgts, function(t) t != tbl && t != base_table &&
                                 tbl %in% target_paths[[t]], logical(1))]
  }

  downstream_keys_for <- function(tbl) {
    keys <- character(0)
    for (t in names(target_forward_edges)) {
      if (t == tbl) next
      for (e in target_forward_edges[[t]]) {
        if (e$left == tbl) keys <- c(keys, e$by_left)
      }
    }
    unique(keys)
  }

  internal_plan <- list(final_cols = list())
  internal_plan$final_cols[[base_table]] <- selections[[base_table]]

  flat_plan_steps <- list(); step_counter <- 1
  left_tbl        <- base_table
  table_aliases   <- list(); table_aliases[[base_table]] <- base_table
  raw_available   <- !is.null(tables_dis)

  base_join_cols <- unique(c(
    unlist(join_map[table_from == base_table, key_from]),
    unlist(join_map[table_to   == base_table, key_to])
  ))
  base_join_cols <- base_join_cols[!is.na(base_join_cols)]
  pipeline_cols  <- unique(c(selections[[base_table]], base_join_cols))

  col_lineage <- list()
  for (col in pipeline_cols) col_lineage[[paste0(base_table, ".", col)]] <- col

  merged_tables   <- c(base_table)
  skipped_targets <- character(0)

  if (length(non_base_targets) == 0) {
    if (length(selections[[base_table]]) == 0) {
      warning("No reachable non-base targets.")
      return(data.table::data.table())
    }
    flat_plan_steps[[1]] <- data.table::data.table(
      step = 1L, operation = "SELECT", target = "final_data",
      details = "Select final columns",
      code = sprintf("final_data <- %s[, .SD, .SDcols = %s]",
                     base_table, fmt_cols(unique(selections[[base_table]])))
    )
    return(data.table::rbindlist(flat_plan_steps))
  }

  for (tbl_name in non_base_targets) {

    if (tbl_name %in% skipped_targets) next
    if (tbl_name %in% merged_tables) {
      internal_plan$final_cols[[tbl_name]] <- selections[[tbl_name]]
      next
    }

    forward_edges <- target_forward_edges[[tbl_name]]
    if (length(forward_edges) == 0) {
      warning("No path to '", tbl_name, "'. Skipping.")
      skipped_targets <- c(skipped_targets, tbl_name)
      next
    }
    skip_this <- FALSE

    for (i in seq_along(forward_edges)) {
      hop     <- forward_edges[[i]]
      from    <- hop$left; to <- hop$right
      by_from <- hop$by_left; by_to <- hop$by_right
      is_last <- (i == length(forward_edges))

      if (to %in% merged_tables) next

      active_join_key <- vapply(
        by_from,
        function(k) col_lineage[[paste0(from, ".", k)]] %||% k,
        character(1),
        USE.NAMES = FALSE
      )

      if (!all(active_join_key %in% pipeline_cols) && i > 1 &&
          (!raw_available || from %in% names(tables_dis))) {
        prev_hop      <- forward_edges[[i - 1]]
        key_in_parent <- prev_hop$by_right
        pipeline_key  <- vapply(
          key_in_parent,
          function(k) col_lineage[[paste0(from, ".", k)]] %||% k,
          character(1),
          USE.NAMES = FALSE
        )

        if (all(pipeline_key %in% pipeline_cols)) {
                  all_from_ds_keys <- downstream_keys_for(from)
                  missing_ds_keys  <- all_from_ds_keys[vapply(all_from_ds_keys, function(k) {
                    mapped <- col_lineage[[paste0(from, ".", k)]] %||% k
                    !(mapped %in% pipeline_cols)
                  }, logical(1))]

                  bridge_cols <- unique(c(key_in_parent, by_from, missing_ds_keys))
                  bridge_name <- paste0("bridge_", from, "_", step_counter)

                  flat_plan_steps[[step_counter]] <- data.table::data.table(
                    step = step_counter, operation = "BRIDGE", target = bridge_name,
                    details = paste("Recover", sQuote(from), "keys:", paste(bridge_cols, collapse = ", ")),
                    code = sprintf("%s <- unique(%s[, .(%s)])",
                                   bridge_name, from, paste(bridge_cols, collapse = ", "))
                  )
                  step_counter <- step_counter + 1

                  cart_flag <- if (allow_cartesian) ", allow.cartesian = TRUE" else ""
                  recovered_name <- paste0("merged_step_", step_counter)
                  rec_merge_code <- if (identical(pipeline_key, key_in_parent))
                    sprintf("%s <- merge(x = %s, y = %s, by = %s, all.x = TRUE%s)",
                            recovered_name, left_tbl, bridge_name, fmt_cols(pipeline_key), cart_flag)
                  else
                    sprintf("%s <- merge(x = %s, y = %s, by.x = %s, by.y = %s, all.x = TRUE%s)",
                            recovered_name, left_tbl, bridge_name, fmt_cols(pipeline_key), fmt_cols(key_in_parent), cart_flag)

                  flat_plan_steps[[step_counter]] <- data.table::data.table(
                    step = step_counter, operation = "MERGE", target = recovered_name,
                    details = paste("Merge recovered keys from", sQuote(from)),
                    code = rec_merge_code
                  )
                  step_counter <- step_counter + 1

                  added_keys <- setdiff(bridge_cols, key_in_parent)
                  pipeline_cols <- unique(c(pipeline_cols, added_keys))
                  for (k in added_keys) col_lineage[[paste0(from, ".", k)]] <- k
                  left_tbl <- recovered_name

                  active_join_key <- vapply(
                    by_from,
                    function(k) col_lineage[[paste0(from, ".", k)]] %||% k,
                    character(1),
                    USE.NAMES = FALSE
                  )
                }
      }

      if (!all(active_join_key %in% pipeline_cols)) {
        warning("Join key(s) ", paste(active_join_key, collapse = ", "),
                " unavailable in pipeline when joining ", sQuote(to), ". Skipping ", sQuote(tbl_name), ".")
        skip_this <- TRUE
        break
      }

      meta_to        <- metadata_dt[table_name == to]
      has_downstream <- length(downstream_targets(to)) > 0
      needed_ds_keys <- if (has_downstream) downstream_keys_for(to) else character(0)
      ids_to         <- if (nrow(meta_to) > 0 && "identifier_columns" %in% names(meta_to))
                          unlist(meta_to$identifier_columns[[1]]) else NULL
      safe_agg       <- is.null(ids_to) || all(ids_to %in% by_to)

      if (!is_last) {
        bridge_keep <- unique(c(by_to, needed_ds_keys))
        target_name <- paste0("bridge_", to)
        new_cols    <- bridge_keep
        code        <- sprintf("%s <- unique(%s[, .(%s)])",
                               target_name, to, paste(bridge_keep, collapse = ", "))
        op_type <- "BRIDGE"; merge_y <- target_name
        detail  <- paste("Bridge-reduce", sQuote(to), "keys:", paste(bridge_keep, collapse = ", "))
      } else if (safe_agg || !has_downstream) {
        selected_cols <- selections[[to]] %||% character(0)
        extra_keys    <- if (has_downstream) setdiff(needed_ds_keys, c(by_to, selected_cols)) else character(0)
        target_name   <- paste0("agg_", to)
        new_cols      <- unique(c(selected_cols, extra_keys))
        agg_rhs       <- terminal_agg_body(to, selected_cols, by_to, extra_keys = extra_keys)
        code          <- sprintf("%s <- %s", target_name, agg_rhs)
        op_type       <- "AGGREGATE"; merge_y <- target_name
        detail        <- paste("Aggregate", sQuote(to), "by", paste(by_to, collapse = ","))
      } else if (allow_cartesian) {
        raw_cols      <- if (raw_available && to %in% names(tables_dis)) names(tables_dis[[to]]) else character(0)
        selected_cols <- selections[[to]] %||% character(0)

        agg_funcs_for_sel <- character(0)
        if (nrow(meta_to) > 0 && length(selected_cols) > 0) {
          m_sel <- meta_to[get(agg_col_name) %in% selected_cols]
          if (nrow(m_sel) > 0 && "aggregation_function" %in% names(m_sel)) {
            agg_funcs_for_sel <- tolower(trimws(as.character(stats::na.omit(m_sel$aggregation_function))))
          }
        }
        needs_agg <- any(agg_funcs_for_sel %in% c("sum", "mean", "median", "min", "max",
                                                   "count", "n", "n_distinct", "paste_unique")) ||
                     (length(raw_cols) > 0 && any(!(selected_cols %in% raw_cols)))

        if (needs_agg) {
          target_name <- paste0("agg_", to)
          new_cols    <- unique(selected_cols)
          agg_rhs     <- terminal_agg_body(to, selected_cols, by_to)
          code        <- sprintf("%s <- %s", target_name, agg_rhs)
          op_type     <- "AGGREGATE"; merge_y <- target_name
          detail      <- paste("Aggregate", sQuote(to), "by", paste(by_to, collapse = ","))
          warning("Table '", to, "' is both terminal and intermediate with aggregated metrics; ",
                  "aggregating first (downstream keys will bridge from raw).")
        } else {
          target_name <- to; merge_y <- to
          new_cols <- unique(c(raw_cols, unlist(meta_to$identifier_columns),
                               selected_cols, needed_ds_keys, by_to))
          op_type <- "RAW_MERGE"
          detail  <- paste("Raw-merge", sQuote(to), "(allow.cartesian = TRUE)")
          warning("Table '", to, "' is both terminal and intermediate; ",
                  "raw-merging with cartesian.")
        }
      } else {
        warning("Cannot safely aggregate '", to, "'. Skipping '", tbl_name, "'.")
        skip_this <- TRUE
        break
      }

      if (op_type != "RAW_MERGE") {
        flat_plan_steps[[step_counter]] <- data.table::data.table(
          step = step_counter, operation = op_type, target = target_name,
          details = detail, code = code)
        step_counter <- step_counter + 1
      }

      merged_name <- paste0("merged_step_", step_counter)
      cart_flag   <- if (allow_cartesian) ", allow.cartesian = TRUE" else ""
      merge_code  <- if (identical(active_join_key, by_to))
        sprintf("%s <- merge(x = %s, y = %s, by = %s, all.x = TRUE%s)",
                merged_name, left_tbl, merge_y, fmt_cols(active_join_key), cart_flag)
      else
        sprintf("%s <- merge(x = %s, y = %s, by.x = %s, by.y = %s, all.x = TRUE%s)",
                merged_name, left_tbl, merge_y, fmt_cols(active_join_key), fmt_cols(by_to), cart_flag)

      flat_plan_steps[[step_counter]] <- data.table::data.table(
        step = step_counter, operation = "MERGE", target = merged_name,
        details = paste("Merge", sQuote(to), "via",
                        paste(active_join_key, collapse = ","), "=", paste(by_to, collapse = ",")),
        code = merge_code)
      step_counter <- step_counter + 1

      for (idx in seq_along(by_to)) {
        col_lineage[[paste0(to, ".", by_to[idx])]] <- active_join_key[idx]
      }
      dropped_by_to <- by_to[!(by_to %in% active_join_key)]
      surviving_new_cols <- setdiff(new_cols, dropped_by_to)
      for (nc in surviving_new_cols) {
        if (is.null(col_lineage[[paste0(to, ".", nc)]])) {
          col_lineage[[paste0(to, ".", nc)]] <- nc
        }
      }

      pipeline_cols       <- unique(c(pipeline_cols, surviving_new_cols))
      left_tbl            <- merged_name
      table_aliases[[to]] <- merged_name
      merged_tables       <- unique(c(merged_tables, to))
    }

    if (skip_this) {
      skipped_targets <- c(skipped_targets, tbl_name)
      next
    }
    internal_plan$final_cols[[tbl_name]] <- selections[[tbl_name]]
  }

  resolved_final_cols <- character(0)
  for (tbl in names(internal_plan$final_cols)) {
    for (col in internal_plan$final_cols[[tbl]]) {
      resolved <- col_lineage[[paste0(tbl, ".", col)]] %||% col
      resolved_final_cols <- c(resolved_final_cols, resolved)
    }
  }
  final_cols_vec <- unique(resolved_final_cols)

  missing_final <- setdiff(final_cols_vec, pipeline_cols)
  if (length(missing_final) > 0) {
    warning("Columns unavailable: ", paste(missing_final, collapse = ", "))
    final_cols_vec <- intersect(final_cols_vec, pipeline_cols)
  }
  if (length(final_cols_vec) == 0)
    return(data.table::rbindlist(flat_plan_steps))

  flat_plan_steps[[step_counter]] <- data.table::data.table(
    step = step_counter, operation = "SELECT", target = "final_data",
    details = "Select final columns",
    code = sprintf("final_data <- %s[, .SD, .SDcols = %s]",
                   left_tbl, fmt_cols(final_cols_vec)))

  data.table::rbindlist(flat_plan_steps)
}

Dijisktra <- function(graph, start_node) {
  nodes <- names(graph)

  dist <- stats::setNames(rep(Inf, length(nodes)), nodes)
  parent <- stats::setNames(rep(NA_character_, length(nodes)), nodes)

  dist[start_node] <- 0

  q <- list(list(first = 0, second = start_node))

  while (length(q) > 0) {
    q <- q[order(sapply(q, function(x) x$first))]
    current <- q[[1]]
    q <- q[-1]

    d <- current$first
    u <- current$second

    if (d > dist[u]) next
    if (is.null(graph[[u]])) next

    for (edge in graph[[u]]) {
      weight <- edge$first
      v <- edge$second

      if (dist[u] + weight < dist[v]) {
        dist[v] <- dist[u] + weight
        parent[v] <- u
        q[[length(q) + 1]] <- list(first = dist[v], second = v)
      }
    }
  }

  return(list(parent = parent, dist = dist))
}



Cost <- function(metadata_dt, tables_dis = NULL) {
  unique_tables <- unique(metadata_dt$table_name)
  table_sizes_vec <- sapply(unique_tables, function(tbl) {
    if (!is.null(tables_dis) && tbl %in% names(tables_dis)) {
      nrow(tables_dis[[tbl]])
    } else {
      1000
    }
  })

  cost_dt <- data.table(
    table_name = unique_tables,
    cost = table_sizes_vec
  )

  min_cost <- min(cost_dt$cost, na.rm = TRUE)
  max_cost <- max(cost_dt$cost, na.rm = TRUE)

  if (max_cost == min_cost) {
    cost_dt[, cost_norm := 1]
  } else {
    cost_dt[, cost_norm := 1 + (cost - min_cost) / (max_cost - min_cost) * 99]
  }
  print(cost_dt)
  return(cost_dt)
}
