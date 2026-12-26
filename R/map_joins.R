#' Discover Potential Join Paths from Metadata and Data
#'
#' Analyzes metadata for explicit joins and optionally scans data to infer
#' additional joins using primary-key uniqueness, value containment, column-name
#' similarity scoring, and coverage filtering. Handles single- and multi-variable
#' join keys.
#'
#' @param metadata_dt A `data.table` containing the master metadata.
#' @param data_list An optional named list of `data.table` objects (names match
#'   `table_name` in `metadata_dt`). If provided, scans data to infer join paths.
#'   Defaults to `NULL`.
#' @param allow_unnamed_joins Logical; if `TRUE` (the default), allows inferred
#'   joins between columns whose names do not match when value-coverage and
#'   distinct-count thresholds are met. Set to `FALSE` to require column-name
#'   similarity for all inferred joins.
#' @param min_unmatched_coverage Numeric between 0 and 1; minimum fraction of
#'   target primary-key values that must appear in a candidate foreign-key
#'   column when column names have no similarity match. Defaults to `0.75`.
#' @param min_unmatched_distinct Integer; minimum number of distinct non-`NA`
#'   values required in a candidate foreign-key column when column names have no
#'   similarity match. Defaults to `5L`.
#' @return A `data.table` representing the "Join Map" with columns:
#'   `table_from`, `table_to`, `key_from`, `key_to` (where `key_from` and
#'   `key_to` are list-columns).
#' @importFrom data.table rbindlist is.data.table data.table
#' @export

map_join_paths <- function(metadata_dt,
                           data_list = NULL,
                           allow_unnamed_joins = TRUE,
                           min_unmatched_coverage = 0.75,
                           min_unmatched_distinct = 5L) {
  if (!data.table::is.data.table(metadata_dt)) {
    stop("'metadata_dt' must be a data.table.")
  }

  `%||%` <- function(a, b) if (is.null(a) || length(a) == 0) b else a

  create_key_string <- function(keys) {
    if (is.list(keys)) keys <- keys[[1]]
    paste(sort(unique(keys)), collapse = ",")
  }

  singularize <- function(w) {
    if (endsWith(w, "ies") && nchar(w) > 4) return(sub("ies$", "y", w))
    if (endsWith(w, "ses") && nchar(w) > 4) return(sub("es$", "", w))
    if (endsWith(w, "s") && !endsWith(w, "ss") && !endsWith(w, "us") && nchar(w) > 3) {
      return(sub("s$", "", w))
    }
    w
  }

  strip_id_suffix <- function(s) {
    sub("_?(key|id|code|num|no)$", "", s)
  }

  normalize_col_tokens <- function(col, tbl = NULL) {
    s <- gsub("([a-z0-9])([A-Z])", "\\1_\\2", col)
    s <- tolower(s)
    s <- sub("^fk_", "", s)
    s <- sub("_fk$", "", s)

    if (grepl("^(id|key)_", s)) {
      s <- paste0(sub("^(id|key)_", "", s), "_id")
    }

    s_nopref <- s
    if (!is.null(tbl) && nzchar(tbl)) {
      t_low <- tolower(tbl)
      if (grepl("^[a-z]{2,}_.+$", s)) {
        pref <- sub("^([a-z]{2,})_.*$", "\\1", s)
        rest <- sub("^[a-z]{2,}_(.+)$", "\\1", s)
        if ((startsWith(t_low, pref) || startsWith(singularize(t_low), pref)) &&
            !grepl("^(key|id|code|num|no)$", rest)) {
          s_nopref <- rest
        }
      }
    }
    if (s_nopref == s) {
      rest_short <- sub("^[a-z]{1,2}_", "", s)
      if (nzchar(rest_short) && !grepl("^(key|id|code|num|no)$", rest_short)) {
        s_nopref <- rest_short
      }
    }
    list(full = s, nopref = s_nopref)
  }

  key_name_score <- function(col_from, col_to, tbl_from, tbl_to) {
    if (tolower(col_from) == tolower(col_to)) return(1.0)

    nf <- normalize_col_tokens(col_from, tbl_from)
    nt <- normalize_col_tokens(col_to,   tbl_to)
    if (nf$nopref == nt$nopref) return(0.95)

    sf <- strip_id_suffix(nf$nopref)
    st <- strip_id_suffix(nt$nopref)
    has_suf_f <- (sf != nf$nopref)
    has_suf_t <- (st != nt$nopref)

    sf_sing <- singularize(sf)
    st_sing <- singularize(st)

    if (nzchar(sf) && nzchar(st) && has_suf_f && has_suf_t) {
      if (sf == st || sf_sing == st_sing) return(0.90)
      if (endsWith(sf, paste0("_", st)) || endsWith(st, paste0("_", sf)) ||
          endsWith(sf_sing, paste0("_", st_sing)) || endsWith(st_sing, paste0("_", sf_sing))) {
        if (min(nchar(sf_sing), nchar(st_sing)) >= 3) return(0.85)
      }
      if ((startsWith(sf_sing, st_sing) || startsWith(st_sing, sf_sing)) &&
          min(nchar(sf_sing), nchar(st_sing)) >= 3) {
        return(0.75)
      }
    }

    tf_sing <- singularize(tolower(tbl_from))
    tt_sing <- singularize(tolower(tbl_to))
    if (has_suf_f && !nzchar(st) && nzchar(sf_sing)) {
      if (sf_sing == tt_sing || (startsWith(tt_sing, sf_sing) && nchar(sf_sing) >= 3)) return(0.80)
    }
    if (has_suf_t && !nzchar(sf) && nzchar(st_sing)) {
      if (st_sing == tf_sing || (startsWith(tf_sing, st_sing) && nchar(st_sing) >= 3)) return(0.80)
    }
    generic_bare <- c("id", "key", "code", "num", "no")
    if (!(nt$nopref %in% generic_bare) && !(nf$nopref %in% generic_bare)) {
      if ((endsWith(nf$nopref, paste0("_", nt$nopref)) && nchar(nt$nopref) >= 3) ||
          (endsWith(nt$nopref, paste0("_", nf$nopref)) && nchar(nf$nopref) >= 3)) {
        return(0.85)
      }
    }
    0.0
  }

  compatible_types <- function(cx, cy) {
    if (cx == cy) return(TRUE)
    num_types <- c("integer", "numeric", "double")
    chr_types <- c("character", "factor")
    (cx %in% num_types && cy %in% num_types) ||
      (cx %in% chr_types && cy %in% chr_types)
  }

  all_paths <- list()

  pks_raw <- metadata_dt[, .(table_name, identifier_columns)]
  pks_raw[, temp_key_string := sapply(identifier_columns, create_key_string)]
  all_pks <- unique(pks_raw, by = c("table_name", "temp_key_string"))
  all_pks[, temp_key_string := NULL]

  gv_col <- if ("grouping_variable" %in% names(metadata_dt)) "grouping_variable"
            else if ("grouping_variables" %in% names(metadata_dt)) "grouping_variables"
            else NULL

  if (!is.null(gv_col)) {
    grouping_keys_raw <- metadata_dt[, .(table_name, gv = get(gv_col))]
    grouping_keys_raw[, temp_key_string := sapply(gv, create_key_string)]
    all_grouping_keys <- unique(grouping_keys_raw, by = c("table_name", "temp_key_string"))
    all_grouping_keys[, temp_key_string := NULL]

    for (i in seq_len(nrow(all_grouping_keys))) {
      from_table_name <- all_grouping_keys[i, table_name]
      key_from <- unlist(all_grouping_keys[i, gv][[1]])
      if (length(key_from) == 0) next

      for (j in seq_len(nrow(all_pks))) {
        to_table_name <- all_pks[j, table_name]
        key_to <- unlist(all_pks[j, identifier_columns][[1]])

        if (from_table_name == to_table_name) next

        if (isTRUE(all.equal(sort(key_from), sort(key_to)))) {
          all_paths[[length(all_paths) + 1]] <- data.table::data.table(
            table_from = from_table_name,
            table_to   = to_table_name,
            key_from   = list(key_from),
            key_to     = list(key_to)
          )
        }
      }
    }
  }

  if (!is.null(data_list)) {
    if (!is.list(data_list) || is.null(names(data_list))) {
      stop("'data_list' must be a named list of data.tables.")
    }
    if (!all(sapply(data_list, data.table::is.data.table))) {
      stop("All elements in 'data_list' must be data.tables.")
    }

    meta_single_pks <- list()
    for (r in seq_len(nrow(all_pks))) {
      t_name <- all_pks[r, table_name]
      pk_vec <- unlist(all_pks[r, identifier_columns][[1]])
      if (length(pk_vec) == 1 && !is.na(pk_vec) && nzchar(pk_vec)) {
        meta_single_pks[[t_name]] <- unique(c(meta_single_pks[[t_name]], pk_vec))
      }
    }
    meta_tables <- unique(metadata_dt$table_name)

    pk_candidates <- list()
    single_pk_set <- list()

    for (tbl_name in names(data_list)) {
      dt <- data_list[[tbl_name]]
      cols_to_check <- if (tbl_name %in% meta_tables) {
        intersect(meta_single_pks[[tbl_name]] %||% character(0), names(dt))
      } else {
        names(dt)
      }

      for (col_name in cols_to_check) {
        col_data <- dt[[col_name]]
        if (is.list(col_data) || is.raw(col_data) || !is.atomic(col_data) || is.logical(col_data)) next
        if (anyNA(col_data) || length(col_data) == 0) next
        if (is.factor(col_data)) col_data <- as.character(col_data)

        if (anyDuplicated(col_data) == 0) {
          pk_candidates[[length(pk_candidates) + 1]] <- list(
            table  = tbl_name,
            column = col_name,
            type   = class(col_data)[1],
            values = col_data
          )
          single_pk_set[[tbl_name]] <- unique(c(single_pk_set[[tbl_name]], col_name))
        }
      }
    }

    inferred_rows <- list()

    for (from_tbl_name in names(data_list)) {
      from_dt  <- data_list[[from_tbl_name]]
      from_pks <- single_pk_set[[from_tbl_name]] %||% character(0)

      for (from_col_name in names(from_dt)) {
        col_data <- from_dt[[from_col_name]]
        if (is.list(col_data) || is.raw(col_data) || !is.atomic(col_data) || is.logical(col_data)) next
        if (is.factor(col_data)) col_data <- as.character(col_data)

        fk_values <- unique(col_data[!is.na(col_data)])
        if (length(fk_values) == 0) next
        fk_type    <- class(col_data)[1]
        is_from_pk <- from_col_name %in% from_pks

        matches <- list()
        for (pk in pk_candidates) {
          if (from_tbl_name == pk$table) next
          if (!compatible_types(fk_type, pk$type)) next

          if (all(fk_values %in% pk$values)) {
            score <- key_name_score(from_col_name, pk$column, from_tbl_name, pk$table)
            cov   <- length(fk_values) / length(pk$values)
            is_pk_to_pk <- is_from_pk && (pk$column %in% (single_pk_set[[pk$table]] %||% character(0)))

            if (is_pk_to_pk && score < 0.70) next
            if (score == 0) {
              if (!allow_unnamed_joins) next
              if (length(fk_values) < min_unmatched_distinct || cov < min_unmatched_coverage) next
            }

            matches[[length(matches) + 1]] <- list(pk = pk, score = score, cov = cov)
          }
        }

        if (length(matches) == 0) next

        best_score <- max(vapply(matches, function(m) m$score, numeric(1)))
        if (best_score > 0) {
          matches <- Filter(function(m) m$score == best_score, matches)
        } else {
          best_cov <- max(vapply(matches, function(m) m$cov, numeric(1)))
          matches <- Filter(function(m) m$cov == best_cov, matches)
        }

        for (m in matches) {
          inferred_rows[[length(inferred_rows) + 1]] <- data.table::data.table(
            table_from = from_tbl_name,
            table_to   = m$pk$table,
            key_from   = from_col_name,
            key_to     = m$pk$column,
            score      = m$score
          )
        }
      }
    }

    if (length(inferred_rows) > 0) {
      inf_dt <- data.table::rbindlist(inferred_rows)
      inf_dt$pair_key <- paste(pmin(inf_dt$table_from, inf_dt$table_to),
                               pmax(inf_dt$table_from, inf_dt$table_to), sep = "|")
      matched_pairs <- unique(inf_dt$pair_key[inf_dt$score > 0])

      if (length(all_paths) > 0) {
        meta_dt_tmp <- data.table::rbindlist(all_paths)
        meta_pairs  <- paste(pmin(meta_dt_tmp$table_from, meta_dt_tmp$table_to),
                             pmax(meta_dt_tmp$table_from, meta_dt_tmp$table_to), sep = "|")
        matched_pairs <- unique(c(matched_pairs, meta_pairs))
      }

      inf_dt <- inf_dt[inf_dt$score > 0 | !(inf_dt$pair_key %in% matched_pairs), ]
      for (k in seq_len(nrow(inf_dt))) {
        all_paths[[length(all_paths) + 1]] <- data.table::data.table(
          table_from = inf_dt$table_from[k],
          table_to   = inf_dt$table_to[k],
          key_from   = list(inf_dt$key_from[k]),
          key_to     = list(inf_dt$key_to[k])
        )
      }
    }
  }

  if (length(all_paths) == 0) {
    warning("No potential join paths were found.")
    return(data.table::data.table(
      table_from = character(), table_to = character(),
      key_from = list(), key_to = list()
    ))
  }

  join_map_raw <- data.table::rbindlist(all_paths)
  ks_from <- sapply(join_map_raw$key_from, create_key_string)
  ks_to   <- sapply(join_map_raw$key_to,   create_key_string)
  swap    <- join_map_raw$table_from > join_map_raw$table_to

  join_map_raw[, temp_join_key := paste(
    ifelse(swap, table_to, table_from),
    ifelse(swap, table_from, table_to),
    ifelse(swap, ks_to, ks_from),
    ifelse(swap, ks_from, ks_to),
    sep = "|"
  )]

  final_map <- unique(join_map_raw, by = "temp_join_key")
  final_map[, temp_join_key := NULL]

  return(final_map)
}
