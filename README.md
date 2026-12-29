# Project Meridian — Package 05: Meridian Online (`meridian_t05`)

## 1. Phase 0: Data Profile & Architecture Design Note

### Business Unit & Source Dataset
* **Business Unit:** Meridian Online (E-commerce sales, returns, and customer analytics)
* **Source Schema:** `samples.tpcds_sf1`
* **Target Catalog:** `meridian_t05` (`landing`, `bronze`, `silver`, `gold`, `gov`, `ops`)

### Source Data Profile Summary
| Entity | Role | Source Row Count | Business / Surrogate Key | Declared Target Grain | Notes & Null Profile |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `web_sales` | Fact | `[fill from query]` | `(ws_order_number, ws_item_sk)` | One row per valid web order line item | Sliced across batches by sold year (`1998`–`2002`) |
| `web_returns` | Fact | `[fill from query]` | `(wr_order_number, wr_item_sk)` | One row per valid returned web order line item | Joins to `web_sales` on `(order_number, item_sk)` |
| `customer` | Dimension (SCD2) | `[fill from query]` | `c_customer_sk` (`c_customer_id`) | One row per customer version (`__START_AT` to `__END_AT`) | Tracks `c_preferred_cust_flag` & `c_email_address` across 3+ versions |
| `item` | Dimension | `[fill from query]` | `i_item_sk` (`i_item_id`) | One row per catalog item | Supplies `i_category` for Visual Data Prep |
| `web_site` | Dimension (RLS) | `[fill from query]` | `web_site_sk` (`web_site_id`) | One row per e-commerce web site | Row-level security filter dimension (multi-site per user) |
| `web_page` | Dimension | `[fill from query]` | `wp_web_page_sk` | One row per web page | Supplies `wp_type` for page-type conversion KPI |
| `date_dim` | Dimension | `[fill from query]` | `d_date_sk` (`d_date`) | One row per calendar date | Conformed role-playing date dimension (sold, shipped, returned) |

### Governance & Security Scope
* **Row-Filter Dimension:** `web_site` (`web_site_id` / `web_site_sk`), backed by `gov.site_entitlements` allowing multiple entitled sites per user; `t07_admins` see all sites.
* **Sensitive Columns (Column Masks):**
  1. Customer Email (`c_email_address` -> `customer_email`): Partially masked unless in `t07_pii_readers`.
  2. Customer Name (`c_first_name`, `c_last_name` -> `customer_full_name`): Masked to initials unless in `t07_pii_readers`.
  3. Financial Net Profit (`ws_net_profit` -> `net_profit`): Masked to `NULL` unless authorized.

### Governed KPIs (Single Metric View: `gold.mv_online_performance`)
1. **Net Sales:** Gross paid sales minus returned amounts (`SUM(sales_net_paid) - COALESCE(SUM(return_amount), 0)`).
2. **Return Rate (Value):** `SUM(return_amount) / NULLIF(SUM(sales_net_paid), 0)`.
3. **Return Rate (Units):** `SUM(return_quantity) / NULLIF(SUM(sales_quantity), 0)`.
4. **Average Order Value (AOV):** `SUM(sales_net_paid) / NULLIF(COUNT(DISTINCT order_number), 0)`.
5. **Average Ship Delay (Days):** `SUM(ship_delay_days) / NULLIF(COUNT(sales_line_count), 0)`.
6. **Page-Type Conversion Share:** Promotional/target `wp_type` net sales divided by total net sales.
7. **Net Profit:** `SUM(net_profit) - COALESCE(SUM(return_net_loss), 0)`.

### System Tables Readability Audit (Free Edition)
* `system.lakeflow.*`: `[Readable / Blocked - fill after running probe]`
* `system.billing.usage`: `[Readable / Blocked - fill after running probe]`
* `system.query.history`: `[Readable / Blocked - fill after running probe]`
* `system.access.table_lineage`: `[Readable / Blocked - fill after running probe]`