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

---

## 2. Phase 2: Silver Layer Data Contract

### Naming & Typing Rules
* **Prefix Stripping:** Legacy TPC-DS column prefixes (`ws_`, `wr_`, `c_`, `i_`, `wp_`, `web_`, `d_`) are renamed to business-friendly `snake_case` across all `silver.*` tables.
* **Explicit Casting:** Surrogate keys and order numbers cast to `BIGINT`; quantities and calendar attributes cast to `INT`; monetary measures cast to `DECIMAL(12,2)` (or `DECIMAL(10,2)` on unit catalog prices); `Y`/`N` flags map to `BOOLEAN`; integer date keys (`*_date_sk`) join against `silver.dim_date` to expose native `DATE` columns (`sold_date`, `ship_date`, `returned_date`).
* **Lineage Retention:** `_batch_id`, `_ingested_at`, and `_source_file` carry forward from Bronze into Silver and `ops.quarantine_*`.

### Fact Validity Expectations & Violation Actions

| Table | Expectation Name | Rule (SQL Constraint) | Action | Justification |
| :--- | :--- | :--- | :--- | :--- |
| `silver.web_sales` | `has_batch_lineage` | `_batch_id IS NOT NULL AND _source_file IS NOT NULL` | `FAIL UPDATE` | Missing file lineage indicates broken ingestion mechanics rather than source noise; stop immediately |
| `silver.web_sales` | `has_promo_reference` | `promo_sk IS NOT NULL` | `KEEP & RECORD` | Organic orders legitimately lack a promotion key; retain revenue rows while monitoring promo coverage |
| `silver.web_sales` | `valid_business_keys` | `order_number IS NOT NULL AND item_sk IS NOT NULL AND customer_sk IS NOT NULL AND web_site_sk IS NOT NULL` | `DROP & QUARANTINE` | Rows missing grain keys, customer FK, or row-filter site FK cannot be attributed or governed by RLS |
| `silver.web_sales` | `valid_monetary_and_qty` | `quantity > 0 AND sales_price >= 0 AND net_paid >= 0` | `DROP & QUARANTINE` | Negative sales amounts or non-positive quantities corrupt revenue and AOV; refunds belong in `web_returns` |
| `silver.web_sales` | `valid_ship_delay_not_before_sold` | `sold_date IS NOT NULL AND ship_date IS NOT NULL AND ship_date >= sold_date` | `DROP & QUARANTINE` | Physical shipments cannot precede order dates; ship-delay outliers skew SLA metrics (Package 05 challenge) |
| `silver.web_sales` | `unique_sales_order_item_key` | `_record_occurrence = 1` | `DROP & QUARANTINE` | Enforces 1 row per `(order_number, item_sk)` in Silver and routes duplicate arrivals to `ops.quarantine_web_sales` |
| `silver.web_returns` | `has_batch_lineage` | `_batch_id IS NOT NULL AND _source_file IS NOT NULL` | `FAIL UPDATE` | Halts update if pipeline metadata contract is broken |
| `silver.web_returns` | `has_return_reason` | `return_reason_sk IS NOT NULL` | `KEEP & RECORD` | Return financial impact remains valid even when a customer omits a return reason code |
| `silver.web_returns` | `valid_return_keys` | `order_number IS NOT NULL AND item_sk IS NOT NULL AND returned_date IS NOT NULL` | `DROP & QUARANTINE` | Missing `(order_number, item_sk)` prevents linking returns back to `web_sales` |
| `silver.web_returns` | `valid_return_amounts_and_qty` | `return_quantity > 0 AND return_amount >= 0` | `DROP & QUARANTINE` | Negative return amounts distort cross-fact return rates |
| `silver.web_returns` | `unique_return_order_item_key` | `_record_occurrence = 1` | `DROP & QUARANTINE` | Enforces 1 row per `(order_number, item_sk)` in Silver and routes duplicates to `ops.quarantine_web_returns` |

### Uniqueness, Quarantine Reconciliation & SCD Type 2 Rules
* **Deduplication:** Static dimensions (`dim_date`, `dim_web_site`, `dim_web_page`, `dim_item`) keep the latest arrival per surrogate key. Fact records rank duplicates deterministically by `(valid_payload_priority, _batch_id, _ingested_at, _source_file)` so valid records win rank `1` and duplicates route to quarantine.
* **Reconciliation Invariant:** Every Bronze fact row satisfies either all `DROP` constraints (entering `silver.<fact>`) or their negation (entering `ops.quarantine_<fact>` with structured `quarantine_reasons`), ensuring `COUNT(bronze) = COUNT(silver) + COUNT(ops.quarantine)`.
* **Customer SCD Type 2 (`AUTO CDC`):** `silver.dim_customer` uses `create_auto_cdc_flow` (`stored_as_scd_type = 2`) keyed on `customer_sk`, tracking changes to `preferred_customer_flag`, `is_preferred_customer`, and `customer_email`. Sequencing maps `_batch_id` to aligned business effective dates (`1990-01-01` for Batch 1, `1999-01-01` for Batch 2, `2000-01-01` for Batch 3, and `make_date(1997 + _batch_id, 1, 1)` thereafter) so `__START_AT` and `__END_AT` support point-in-time joins against historical TPC-DS transaction dates in Phase 3.

---

## 3. Phase 3: Gold Star Schema & Unity Catalog Metric View

### Conformed Star Schema Diagram
```mermaid
erDiagram
    DIM_DATE ||--o{ FCT_WEB_SALES : "sold_date_sk / ship_date_sk"
    DIM_DATE ||--o{ FCT_WEB_RETURNS : "returned_date_sk / sold_date_sk"
    DIM_WEB_SITE ||--o{ FCT_WEB_SALES : "web_site_sk (RLS)"
    DIM_WEB_SITE ||--o{ FCT_WEB_RETURNS : "web_site_sk (RLS)"
    DIM_WEB_PAGE ||--o{ FCT_WEB_SALES : "web_page_sk"
    DIM_WEB_PAGE ||--o{ FCT_WEB_RETURNS : "web_page_sk"
    DIM_ITEM ||--o{ FCT_WEB_SALES : "item_sk"
    DIM_ITEM ||--o{ FCT_WEB_RETURNS : "item_sk"
    DIM_CUSTOMER ||--o{ FCT_WEB_SALES : "customer_version_sk (PIT @ sold_date)"
    DIM_CUSTOMER ||--o{ FCT_WEB_RETURNS : "customer_version_sk (PIT @ returned_date)"
    FCT_WEB_SALES ||--o| FCT_WEB_RETURNS : "(order_number, item_sk)"

    FCT_WEB_SALES {
        string sales_line_key PK
        bigint order_number
        bigint item_sk FK
        bigint customer_version_sk FK
        bigint web_site_sk FK
        bigint web_page_sk FK
        bigint sold_date_sk FK
        int quantity
        int ship_delay_days
        boolean is_conversion_page_type
        decimal gross_sales_amount
        decimal net_profit
    }
    FCT_WEB_RETURNS {
        string return_line_key PK
        bigint order_number
        bigint item_sk FK
        bigint customer_version_sk FK
        bigint web_site_sk FK
        bigint returned_date_sk FK
        int return_quantity
        decimal return_amount
        decimal return_net_loss
    }
    DIM_CUSTOMER {
        bigint customer_version_sk PK
        bigint customer_sk
        string customer_id
        string customer_full_name
        string customer_email
        string preferred_customer_flag
        date valid_from_date
        date valid_to_date
        boolean is_current_version
    }

---

## 4. Phase 4: Unity Catalog Governance & Security Model

### Governed Tag Taxonomy
| Governed Tag Key | Allowed Values | Target Objects |
| :--- | :--- | :--- |
| `sensitivity_level` | `public`, `internal`, `confidential`, `restricted` | All 6 schemas + sensitive Gold columns |
| `personal_data_type` | `none`, `direct_pii_email`, `direct_pii_name`, `financial_profit` | `gold.dim_customer` PII columns & `gold.fct_web_sales.net_profit` |
| `medallion_layer` | `landing`, `bronze`, `silver`, `gold`, `governance`, `operations` | `meridian_t05` schemas |

### Role-Based & Entitlement-Driven Access Matrix
| Principal / Persona | Catalog & Schema Access | Row Visibility (`web_site` RLS) | `customer_email` & `customer_full_name` | `net_profit` (`ws_net_profit`) |
| :--- | :--- | :--- | :--- | :--- |
| **`t05_admins` + `t05_pii_readers`** (Executive / Compliance Admin) | `gold` (plus owner access for admin) | **All web sites** (`is_account_group_member('t05_admins')`) | **Unmasked** cleartext | **Unmasked** `DECIMAL(12,2)` |
| **`t05_admins` only** (Platform / Operations Admin — default setup) | `gold` (plus owner access for admin) | **All web sites** | **Masked** (`j***@domain.com`, `J. [REDACTED]`) | **Masked** (`NULL`) |
| **Entitled Analyst + `t05_pii_readers`** (Regional Finance / CRM Lead) | `meridian_t05.gold` **only** | **Entitled subset** (multi-site rows in `gov.site_entitlements`) | **Unmasked** cleartext | **Unmasked** `DECIMAL(12,2)` |
| **Standard Business User** (`account users`, in neither group) | `meridian_t05.gold` **only** | **Entitled subset** (multi-site rows in `gov.site_entitlements`; 0 rows if unmapped) | **Masked** (`j***@domain.com`, `J. [REDACTED]`) | **Masked** (`NULL`, propagating `NULL` to `MEASURE(net_profit)`) |

### Pipeline Refresh Identity & Silent-Filtering Safeguards
* **Owner Refresh Identity:** `meridian_t05_pipeline` refreshes under the pipeline owner's identity. No row filters or column masks are placed on `bronze.*` or `silver.*` (which have zero consumer `SELECT` grants), and `gold.fct_web_sales` / `gold.fct_web_returns` resolve dimension keys exclusively from unfiltered `silver.*` tables so materialized Gold datasets retain complete data even if the owner tests restricted group memberships.
* **Declarative Persistence:** Row filters (`row_filter=...`) and column masks (`MASK ...`) are declared both via `ALTER MATERIALIZED VIEW` and inside `src/pipeline/03_gold.py` so pipeline updates preserve security metadata instead of reverting imperative DDL changes.

---

## 5. Phase 5: Orchestration with Declarative Automation Bundles & Lakeflow Jobs

### Handling Pre-Existing Section 5 Objects (`databricks bundle deployment bind`)
* **Decision:** Define all six schemas (`landing`, `bronze`, `silver`, `gold`, `gov`, `ops`), the Managed Volume (`landing.raw_files`), and `meridian_t05_pipeline` as explicit YAML bundle resources, and attach them to the existing workspace objects using `databricks bundle deployment bind` prior to `databricks bundle deploy`.
* **Justification:** Recreating Section 5 schemas or volumes from scratch would delete the landed batch files (`batch_001`–`batch_003`), erase Phase 1's Bronze Delta Lake transaction history, wipe Phase 2's multi-batch SCD Type 2 customer history, and consume daily serverless compute quota. Referencing them purely as variables would leave schema/volume drift outside bundle governance. Resource binding lets the bundle own and update the existing Unity Catalog objects and pipeline in place without destroying data.

### Target & Preset Strategy on Databricks Free Edition
* **Variables:** `trainee` (`05`), `catalog` (`meridian_t05`), and `warehouse` (resolved dynamically via `lookup` on `Serverless Starter Warehouse`).
* **Targets:**
  * `dev` (`default: true`, `mode: development`): Sets `presets.trigger_pause_status: PAUSED` so schedules deploy paused during testing, and sets `presets.name_prefix: ""` so DAB updates `meridian_t05_pipeline` and the six `meridian_t05` schemas directly rather than creating `[dev ...]` duplicates that would collide with Free Edition's single-active-pipeline limit.
  * `prod`: Sets `presets.trigger_pause_status: UNPAUSED` and `pipelines_development: false` so Phase 10's scheduled production run activates automatically, while running under the workspace owner identity since Free Edition operates as a single-user workspace without dedicated service principals.

### End-to-End Job DAG (`meridian_t05_job`) & Concurrency
1. `01_governance_setup` (`sql_task`): Runs `src/governance/01_apply_governance.sql` first so `gov` entitlement tables, RLS/CLS UDFs, tags, and grants exist before pipeline materialized views reference them.
2. `02_file_landing` (`notebook_task`): Runs `src/simulator/01_land_batches.py` driven by job parameter `batch_number` (`auto` picks the next sequential batch; passing an integer targets a specific batch).
3. `03_medallion_pipeline` (`pipeline_task`): Runs incremental Bronze -> Silver -> Gold refresh on `meridian_t05_pipeline`.
4. `04a_metric_views` (`sql_task`) & `04b_visual_data_prep` (`notebook_task` over `.designer.ipynb`): Run in parallel (2 concurrent tasks, respecting Free Edition's 5-concurrent-task ceiling).
5. `05_data_quality_gate` (`notebook_task`): Evaluates 6 post-load checks (non-empty Gold tables, zero duplicate grain keys, zero orphan dimension FKs, Bronze = Silver + Quarantine reconciliation, sensitive-column mask compliance, and quarantine SLA threshold), logs every check row to `meridian_t05.ops.dq_run_results`, and fails the job if any check fails.