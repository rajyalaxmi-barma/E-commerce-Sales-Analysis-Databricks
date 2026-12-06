# E-Commerce Sales Analytics Platform: Medallion Architecture on Databricks

A Lakeflow Spark Declarative Pipelines project (PySpark) that turns a messy e-commerce orders CSV into
trusted Gold tables, then shows the results in a Databricks AI/BI dashboard.

**Business problem:** An online store exports its orders to a CSV file, and managers want to know how much
revenue each city, category, product and payment mode brings in, and how many orders are delivered or cancelled.
The file has duplicate rows, extra spaces, mixed capitals, blank values and impossible quantities and prices.
This pipeline cleans the data automatically and can be re-run with one click.

## Architecture

![End-to-end data flow](images/architecture.png)

Source CSV -> Bronze -> Silver (clean + rejected) -> Gold (7 tables) -> AI/BI dashboard

## Tools
Databricks, Unity Catalog Volume, Lakeflow Spark Declarative Pipelines, PySpark, Databricks AI/BI Dashboards

## Dataset
Orders file `ecommerce_orders.csv`: 2,000 rows, 11 columns, covering January to December 2025.
It has 12 products, 5 categories, 8 cities and 5 payment modes.

## Project structure
- `data/`: the raw CSV
- `pipeline/`: the PySpark files (Bronze, Silver, Gold)
- `docs/`: cleaning rules
- `images/`: architecture diagram
- `screenshots/`: pipeline graph, data quality result, Gold tables, dashboard pages

## How to run
1. In Databricks, create the catalog `ecommerce_sdp` and a volume named `landing`.
2. Upload `data/ecommerce_orders.csv` into the volume.
3. Create an ETL pipeline, and set the default catalog to `ecommerce_sdp` and the default schema to the schema that holds your volume.
4. Add the PySpark files from `pipeline/` and click Run pipeline.
5. Check that bronze rows = valid rows + rejected rows + duplicate rows.
6. Build the AI/BI dashboard on the Gold tables.

## Pipeline layers
| Layer | Purpose | Tables |
|---|---|---|
| Bronze | Raw data, loaded as is | bronze_orders |
| Silver | Cleaned, typed, validated | silver_orders_cleaned, silver_orders_typed, silver_orders_validated, silver_orders, silver_orders_rejected |
| Gold | Business-ready summaries | gold_delivered_orders, gold_city_sales, gold_category_sales, gold_product_sales, gold_payment_analysis, gold_order_summary, gold_sales_summary |

## Results
| Metric | Value |
|---|---|
| Bronze rows | 2,000 |
| Valid rows | 1,912 |
| Rejected rows | 68 |
| Duplicates removed | 20 |
| Reconciliation | Passed (2,000 = 1,912 + 68 + 20) |
| Delivered orders | 1,190 |
| Total revenue (delivered) | ₹57.89 lakh |
| Average order value | ₹4,864 |
| Delivery rate | 62.2% |
| Cancellation rate | 9.1% |

## Key insights
- Net Banking has the highest revenue and the highest average transaction value
- Office Chair is the top product by revenue
- Revenue uses delivered orders only; order lifecycle uses all valid orders

## Dashboard pages
Executive Overview, Product Analysis, Payment Analysis, Order Lifecycle

## Cleaning rules
See [docs/cleaning_rules.md](docs/cleaning_rules.md)

## Screenshots

### Pipeline graph
![Pipeline graph](screenshots/pipeline_graph.png)

### Dashboard: Executive Overview
![Executive Overview](screenshots/dashboard_executive_overview.png)

### Dashboard: Product Analysis
![Product Analysis](screenshots/dashboard_product_analysis.png)

### Dashboard: Payment Analysis
![Payment Analysis](screenshots/dashboard_payment_analysis.png)

### Dashboard: Order Lifecycle
![Order Lifecycle](screenshots/dashboard_order_lifecycle.png)