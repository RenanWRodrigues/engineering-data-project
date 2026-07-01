# Runbook — Power BI Setup

**Audience:** Data Analysts and BI Developers connecting Power BI to the Gold Layer.  
**Time to complete:** ~20 minutes.  
**Last updated:** 2026-06-28

---

## Prerequisites

- [ ] Power BI Desktop installed ([download](https://powerbi.microsoft.com/desktop))
- [ ] Databricks workspace with Gold Layer tables populated (see [`databricks-setup.md`](databricks-setup.md))
- [ ] Databricks personal access token with read access to `engineering_data.gold.*`
- [ ] A Databricks SQL Warehouse running (serverless or classic)

---

## Overview

Power BI connects to the Gold Layer exclusively via **DirectQuery**. This means:

- Queries run live against Delta tables in Databricks — no data is imported to Power BI
- The dashboard always reflects the current state of the Gold Layer
- Filter actions and slicers push SQL predicates to Databricks — no full table scans in Power BI memory

**Connection architecture:**

```
Power BI Desktop / Service
        │
        │ DirectQuery (SQL over ODBC)
        ▼
Databricks SQL Warehouse
        │
        │ SQL queries on Delta tables
        ▼
engineering_data.gold.*  (fact_orders, dim_customer, dim_date, ...)
```

---

## Step 1 — Get Your Databricks Connection Details

You need three values from your Databricks workspace:

**1. Server Hostname**

In Databricks UI → SQL Warehouses → {your warehouse} → Connection Details

```
Server hostname: <workspace-id>.cloud.databricks.com
```

**2. HTTP Path**

Same tab → HTTP Path:

```
HTTP Path: /sql/1.0/warehouses/<warehouse-id>
```

**3. Personal Access Token**

Settings → Developer → Access tokens → Generate new token (if you don't already have one).

---

## Step 2 — Connect Power BI to Databricks

1. Open **Power BI Desktop**
2. Click **Get Data** (Home tab)
3. Search for **Databricks** → Select **Azure Databricks** (works for all cloud providers)
4. Enter the connection details:

| Field | Value |
|---|---|
| Server Hostname | `<workspace-id>.cloud.databricks.com` |
| HTTP Path | `/sql/1.0/warehouses/<warehouse-id>` |
| Data Connectivity Mode | **DirectQuery** |

5. Click **OK**
6. When prompted for authentication, choose **Personal Access Token**
7. Paste your Databricks token
8. Click **Connect**

---

## Step 3 — Select Gold Layer Tables

In the Navigator dialog:

1. Expand **engineering_data** → **gold**
2. Select all required tables:
   - `fact_orders` ✓
   - `fact_order_items` ✓
   - `dim_customer` ✓
   - `dim_product` ✓
   - `dim_category` ✓
   - `dim_date` ✓
   - `agg_revenue_daily` ✓
3. Click **Load** (not Transform Data — no transformations should happen here)

---

## Step 4 — Verify the Data Model

In Power BI Desktop → Model view, verify the relationships match the Star Schema:

| From | To | Cardinality | Direction |
|---|---|---|---|
| `fact_orders[customer_sk]` | `dim_customer[customer_sk]` | Many-to-one | Single |
| `fact_orders[order_date_sk]` | `dim_date[date_sk]` | Many-to-one | Single |
| `fact_order_items[order_sk]` | `fact_orders[order_sk]` | Many-to-one | Single |
| `fact_order_items[product_sk]` | `dim_product[product_sk]` | Many-to-one | Single |
| `dim_product[category_sk]` | `dim_category[category_sk]` | Many-to-one | Single |
| `agg_revenue_daily[date_sk]` | `dim_date[date_sk]` | Many-to-one | Single |

If relationships were not detected automatically:
- Manage Relationships → New → set From/To columns manually
- Verify referential integrity: all `fact_orders.customer_sk` values exist in `dim_customer`

---

## Step 5 — Hide Technical Columns

Technical metadata columns should not appear in reports. Hide them to keep the field list clean:

In each table, right-click each column and select **Hide in report view**:

| Table | Columns to hide |
|---|---|
| All tables | `_batch_id`, `_gold_created_at` |
| `dim_customer` | `_is_current`, `_valid_from`, `_valid_to` |
| `dim_product` | `_is_current`, `_valid_from`, `_valid_to` |
| `fact_orders` | `year`, `month` (use `dim_date` instead) |
| `fact_order_items` | `year`, `month`, `order_date_sk` |

Keep these columns visible for filtering and DAX measures:
- `dim_customer._is_current` — filter to current customers in measures
- `dim_date.date_sk` — used as the relationship key

---

## Step 6 — Create Core DAX Measures

Create a dedicated **Measures** table to keep all calculations organized:

```
Home → Enter Data → Name: "Measures" → Load
```

**Sales measures:**

```dax
TotalRevenue =
SUM(fact_orders[total_amount])

OrderCount =
DISTINCTCOUNT(fact_orders[order_id])

AvgOrderValue =
DIVIDE([TotalRevenue], [OrderCount], 0)

TotalDiscount =
SUM(fact_orders[discount_amount])

DiscountRate =
DIVIDE([TotalDiscount], [TotalRevenue] + [TotalDiscount], 0)
```

**Time intelligence measures:**

```dax
RevenueMonthToDate =
CALCULATE([TotalRevenue], DATESMTD(dim_date[full_date]))

RevenueYearToDate =
CALCULATE([TotalRevenue], DATESYTD(dim_date[full_date]))

RevenueGrowthMoM =
VAR _CurrentMonth =
    CALCULATE([TotalRevenue], DATESMTD(dim_date[full_date]))
VAR _PreviousMonth =
    CALCULATE(
        [TotalRevenue],
        DATEADD(DATESMTD(dim_date[full_date]), -1, MONTH)
    )
RETURN
    DIVIDE(_CurrentMonth - _PreviousMonth, _PreviousMonth, 0)
```

**Customer measures:**

```dax
UniqueCustomers =
CALCULATE(
    DISTINCTCOUNT(fact_orders[customer_sk]),
    fact_orders[customer_sk] <> -1
)

AvgRevenuePerCustomer =
DIVIDE([TotalRevenue], [UniqueCustomers], 0)
```

---

## Step 7 — Open the Pre-built Dashboard

The `.pbix` file in `dashboards/power_bi/` contains pre-built reports with all measures and relationships configured.

1. **File → Open** → Navigate to `dashboards/power_bi/engineering_data_project.pbix`
2. Update the data source credentials (the file will prompt on first open)
3. Refresh the model: **Home → Refresh**

---

## Step 8 — Publish to Power BI Service (optional)

To share dashboards with stakeholders:

1. **Home → Publish** in Power BI Desktop
2. Select your Power BI workspace
3. In Power BI Service → Datasets → {dataset} → Settings → Data Source Credentials
4. Enter the Databricks connection credentials
5. Configure scheduled refresh if needed (though DirectQuery is always live)

---

## Performance Considerations

**Why `agg_revenue_daily` exists:**
- `fact_orders` scans for daily revenue trends would read the full (year, month) partitions
- `agg_revenue_daily` is pre-computed by the Gold job — queries read 1 row per day instead
- Use `agg_revenue_daily` for time-series charts; use `fact_orders` for drill-downs by customer

**Disable auto date/time in Power BI:**

```
File → Options and settings → Options → Data Load
→ Uncheck "Auto date/time for new files"
```

`dim_date` provides all time-intelligence columns — Power BI's built-in date hierarchy is redundant and adds hidden tables.

**Use `dim_date` as the single date axis** in all visuals — never drag `fact_orders.order_date` directly, as it bypasses the `dim_date` relationships needed for DAX time-intelligence functions.

---

## Troubleshooting

### "Cannot connect to the server"

- Verify the SQL Warehouse is running (Databricks UI → SQL Warehouses)
- Check that the HTTP Path is correct (copy it fresh from the Connection Details tab)
- Verify the personal access token has not expired

### "No tables visible in Navigator"

- Confirm the Gold Layer tables exist: run `SHOW TABLES IN engineering_data.gold` in Databricks SQL Editor
- Verify the token has read permission on `engineering_data.gold.*`

### DirectQuery is slow

- Check that the SQL Warehouse has enough clusters (scale up to 2+ for concurrent users)
- Ensure ZORDER is applied to the most-filtered columns (already configured by the Gold job)
- For heavy time-series visuals, switch them to use `agg_revenue_daily` instead of `fact_orders`

### SCD2 dimension showing duplicate customer names

- Filter dimensions to current records in all visuals and measures:

```dax
TotalRevenue_CurrentCustomers =
CALCULATE(
    [TotalRevenue],
    FILTER(dim_customer, dim_customer[_is_current] = TRUE())
)
```

- Or add `dim_customer[_is_current] = TRUE` as a visual-level filter on all customer-related visuals
