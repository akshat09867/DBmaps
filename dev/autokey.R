library(data.table)

users <- data.table(
  id_user = 1:5,
  username = c("alice", "bob", "charlie", "david", "eve"),
  signup_date = as.Date("2026-01-01") + 1:5
)

test_D <- discover_metadata(list(Users = users))

print(test_D)



library(data.table)


order_details <- data.table(
  order_id = c(1, 1, 2, 2, 3),
  product_id = c(10, 20, 10, 30, 20),
  quantity = c(2, 5, 3, 1, 10)
)

test_C <- discover_metadata(list(OrderDetails = order_details))


print(test_C)



library(data.table)

tax_rates <- data.table(
  tax_id = 1,
  tax_name = "Standard",
  rate = 0.05
)

sales <- data.table(
  sale_id = 1:4,
  tax_id = c(1, 1, 1, 1),
  amount = c(100, 200, 150, 300)
)

test_B <- discover_metadata(list(TaxRates = tax_rates, Sales = sales))
print(test_B)



library(data.table)

payments <- data.table(
  transaction_id = 1:5,
  amount_paid = c(15.50, 42.00, 10.99, 99.99, 5.00), # All unique values!
  is_valid = c(1, 2, 3, 4, 5),                       # All unique values!
  invoice_void = c(101, 102, 103, 104, 105)          # All unique values!
)

test_A <- discover_metadata(list(Payments = payments))

print(test_A)
