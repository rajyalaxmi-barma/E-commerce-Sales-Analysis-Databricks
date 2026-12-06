# Data Cleaning and Validation Rules

## Step 1: Cleaning (silver_orders_cleaned)
| Rule | What it does |
|---|---|
| Trim spaces | Removes spaces at the start and end of text |
| Collapse spaces | Replaces many spaces in a row with one |
| Standardize case | City, product, category and status use Title Case; payment mode uses UPPER CASE |

Example: `delivered`, `DELIVERED` and ` Delivered` all become `Delivered`.

## Step 2: Typing and deduplication (silver_orders_typed)
| Rule | What it does |
|---|---|
| Blank to NULL | Empty text becomes NULL |
| Date conversion | order_date becomes a DATE (accepts yyyy-MM-dd and dd/MM/yyyy) |
| Number conversion | quantity becomes INT, unit_price becomes DECIMAL(12,2), bad values become NULL |
| order_amount | Calculated as quantity × unit_price |
| Remove duplicates | Rows that are exact copies on all business columns are dropped (20 rows) |

## Step 3: Validation rules (silver_orders_validated)
A row that breaks any rule goes to `silver_orders_rejected` with a
`rejection_reason`. Other rows go to `silver_orders`.

| Rule | Condition |
|---|---|
| R1 | order_id must not be empty |
| R2 | order_date must be a valid date |
| R3 | quantity must be greater than 0 |
| R4 | unit_price must be greater than 0 |
| R5 | customer_id, product_name, category, city and payment_mode must not be empty |
| R6 | order_status must be Delivered, Shipped, Processing, Cancelled or Returned |

Note: customer_name is allowed to be empty.

## Business rules in Gold
- Revenue and sales analysis use Delivered orders only.
- Order lifecycle analysis uses all valid orders.
- Delivery rate = Delivered orders ÷ valid orders.
- Cancellation rate = Cancelled orders ÷ valid orders.

## Reconciliation
2,000 raw rows = 1,912 valid + 68 rejected + 20 duplicates removed.