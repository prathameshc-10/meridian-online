-- ============================================================================
-- PHASE 3 (Steps 4 & 5): Cross-Fact Unity Catalog Metric View
-- Object: meridian_t05.gold.mv_online_performance
-- ============================================================================

CREATE OR REPLACE VIEW meridian_t05.gold.mv_online_performance
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: >-
  Single governed KPI semantic layer for Meridian Online (Package 05). Combines
  gold.fct_web_sales and gold.fct_web_returns at (order_number, item_sk) with
  point-in-time SCD Type 2 customer attributes and multi-site RLS dimensions.
source: meridian_t05.gold.fct_web_sales

joins:
  - name: web_returns
    source: meridian_t05.gold.fct_web_returns
    'on': source.order_number = web_returns.order_number AND source.item_sk = web_returns.item_sk
    rely:
      at_most_one_match: true
  - name: dim_date
    source: meridian_t05.gold.dim_date
    'on': source.sold_date_sk = dim_date.date_sk
    rely:
      at_most_one_match: true
  - name: dim_web_site
    source: meridian_t05.gold.dim_web_site
    'on': source.web_site_sk = dim_web_site.web_site_sk
    rely:
      at_most_one_match: true
  - name: dim_web_page
    source: meridian_t05.gold.dim_web_page
    'on': source.web_page_sk = dim_web_page.web_page_sk
    rely:
      at_most_one_match: true
  - name: dim_item
    source: meridian_t05.gold.dim_item
    'on': source.item_sk = dim_item.item_sk
    rely:
      at_most_one_match: true
  - name: dim_customer
    source: meridian_t05.gold.dim_customer
    'on': source.customer_version_sk = dim_customer.customer_version_sk
    rely:
      at_most_one_match: true

dimensions:
  - name: sold_date
    expr: source.sold_date
    display_name: Order Date
    comment: Calendar date when the web order was placed (YYYY-MM-DD).
    synonyms:
      - purchase date
      - transaction date
  - name: calendar_year
    expr: dim_date.calendar_year
    display_name: Order Year
    comment: Four-digit calendar year of the web order.
    synonyms:
      - year
      - sales year
  - name: quarter_name
    expr: dim_date.quarter_name
    display_name: Order Quarter
    comment: Calendar year and quarter label (for example 1999Q2).
    synonyms:
      - quarter
  - name: year_month
    expr: dim_date.year_month
    display_name: Order Year-Month
    comment: Year and month string (YYYY-MM) for monthly KPI trend charts.
    synonyms:
      - month
      - sales month
  - name: web_site_id
    expr: dim_web_site.web_site_id
    display_name: Web Site ID
    comment: Business web site identifier governed by multi-site row-level security.
    synonyms:
      - site id
  - name: site_name
    expr: dim_web_site.site_name
    display_name: Web Site Name
    comment: Display name of the Meridian Online e-commerce web site (row-filter breakdown dimension).
    synonyms:
      - website
      - web site
      - storefront
  - name: company_name
    expr: dim_web_site.company_name
    display_name: Operating Company
    comment: Operating company name associated with the e-commerce web site.
  - name: page_type
    expr: dim_web_page.page_type
    display_name: Web Page Type
    comment: Merchandising classification of the web page (order, ad, dynamic, protected, general, welcome, feedback).
    synonyms:
      - channel page type
  - name: item_category
    expr: dim_item.item_category
    display_name: Item Category
    comment: Top-level product merchandising category.
    synonyms:
      - category
      - product category
  - name: item_class
    expr: dim_item.item_class
    display_name: Item Class
    comment: Sub-category merchandising product class.
  - name: brand_name
    expr: dim_item.brand_name
    display_name: Brand Name
    comment: Product brand name.
    synonyms:
      - brand
  - name: customer_id
    expr: dim_customer.customer_id
    display_name: Customer ID
    comment: Pseudonymous business customer identifier safe for customer-level analytics without PII exposure.
    synonyms:
      - customer
      - shopper id
  - name: preferred_customer_flag
    expr: dim_customer.preferred_customer_flag
    display_name: Preferred Customer Tier (At Purchase)
    comment: Historical SCD Type 2 customer loyalty tier (Y or N) valid at the date of the order.
    synonyms:
      - loyalty flag
      - preferred status
      - vip status
  - name: birth_country
    expr: dim_customer.birth_country
    display_name: Customer Country
    comment: Customer country attribute from the point-in-time customer profile.

measures:
  - name: net_sales
    expr: SUM(source.gross_sales_amount) - COALESCE(SUM(web_returns.return_amount), 0)
    display_name: Net Sales
    comment: Gross customer paid sales minus returned merchandise amount across matched order lines.
    synonyms:
      - net revenue
      - sales after returns
  - name: return_rate_value
    expr: COALESCE(SUM(web_returns.return_amount), 0) / NULLIF(SUM(source.gross_sales_amount), 0)
    display_name: Return Rate (Value)
    comment: Ratio of total returned merchandise value to gross paid sales value (0 to 1 decimal ratio of sums).
    synonyms:
      - dollar return rate
      - revenue return rate
  - name: return_rate_units
    expr: CAST(COALESCE(SUM(web_returns.return_quantity), 0) AS DOUBLE) / NULLIF(CAST(SUM(source.quantity) AS DOUBLE), 0)
    display_name: Return Rate (Units)
    comment: Ratio of total returned units to total sold units (0 to 1 decimal ratio of sums).
    synonyms:
      - unit return rate
      - quantity return rate
  - name: average_order_value
    expr: SUM(source.gross_sales_amount) / NULLIF(COUNT(DISTINCT source.order_number), 0)
    display_name: Average Order Value (AOV)
    comment: Gross paid sales divided by distinct web order count.
    synonyms:
      - AOV
      - basket size
  - name: avg_ship_delay_days
    expr: CAST(SUM(source.ship_delay_days) AS DOUBLE) / NULLIF(CAST(COUNT(1) AS DOUBLE), 0)
    display_name: Average Ship Delay (Days)
    comment: Average calendar days elapsed between order sold_date and ship_date across valid order lines.
    synonyms:
      - ship delay
      - fulfillment latency
  - name: page_type_conversion_rate
    expr: CAST(COUNT(DISTINCT CASE WHEN source.is_conversion_page_type THEN source.order_number END) AS DOUBLE) / NULLIF(CAST(COUNT(DISTINCT source.order_number) AS DOUBLE), 0)
    display_name: Page-Type Conversion Share
    comment: Share of distinct web orders converted on targeted commercial page types (order, ad, dynamic, protected) out of total distinct orders.
    synonyms:
      - page conversion
      - targeted page share
  - name: net_profit
    expr: SUM(source.net_profit) - COALESCE(SUM(web_returns.return_net_loss), 0)
    display_name: Net Profit
    comment: Total order net profit minus return net losses; evaluates to NULL when net_profit is masked for unauthorized users.
    synonyms:
      - profit
      - margin after returns
$$;