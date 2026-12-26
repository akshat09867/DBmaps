# data_list <- list(
#   customers=customers,
#   products=products,
#   transactions=transactions,
#   views=views
# )
# z <- discover_metadata(data_list=data_list, tau=.3)
# print(z)
# print(map_join_paths(z, data_list))



customer <- data.table(customer_id = 1:3, name = c("A", "B", "C"))
product  <- data.table(product_id = 10:12, sku = c("X", "Y", "Z"))
view     <- data.table(
  view_id = c(1, 2, 3, 4),
  customer_id = c(1, 1, 2, 3),
  product_id = c(10, 10, 11, 12)
)

# Also test a pure event log with NO unique key and duplicate product_id rows
events <- data.table(
  product_id = c(10, 10, 11, 11),
  ts = as.POSIXct("2026-01-01") + 1:4
)

order_details <- data.table(
  order_id   = c(1, 1, 2, 2),
  product_id = c(10, 20, 10, 30),
  qty        = c(1, 2, 1, 5)
)

dl <- list(
  customer=customer,
  product=product,
  view=view,
  events=events,
  order_details=order_details
)

# print(discover_metadata(dl))
# print(map_join_paths(discover_metadata(dl), dl))



users <- data.table(id_user = 1:3, handle = c("u1", "u2", "u3"))
posts <- data.table(post_id = 100:102, id_user = c(1, 1, 2))

dl1 <- list(
  users= users,
  posts=posts
)
# print(discover_metadata(dl1));
# print(map_join_paths(discover_metadata(dl1), dl1));




library(data.table)

# 1. Single-column "unique" PK with an NA
customers_na <- data.table(
  customer_id = c(1, 2, 3, NA),
  name = c("A", "B", "C", "D")
)

# 2. Parent table for FK fallback test
products_na <- data.table(
  product_id = c(10, 20, 30),
  sku = c("X", "Y", "Z")
)

# 3. Keyless table whose FK-fallback grain is "unique" together, but contains NA
order_items_na <- data.table(
  customer_id = c(1, 2, NA, 3),
  product_id  = c(10, 20, 10, NA),
  qty         = c(1, 2, 3, 4)
)

dl_na <- list(
  customers = customers_na,
  products = products_na,
  order_items = order_items_na
)

z_na <- discover_metadata(dl_na)
print(z_na)
print(map_join_paths(z_na, dl_na))
