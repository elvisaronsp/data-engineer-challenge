### Design Process

### 1. Overview
The goal was to build an end-to-end data pipeline for an eCommerce company that relies on multiple PostgreSQL databases and a public API.  
The pipeline needed to collect data from different sources, transform it into a dimensional model, and load it into a centralized Data Warehouse for analytical queries.

The main tools used were **Apache Airflow**, **PostgreSQL**, **Python (psycopg2)**, and **Docker Compose** to make the environment reproducible and isolated.

---

### 2. Architecture and Approach
I structured the project around a layered approach that follows a simplified **Medallion / Kimball hybrid** model:

1. **Staging layer:** temporary schema where data is extracted as-is from the source databases and API.  
2. **DW layer:** cleansed and conformed tables organized into facts and dimensions.  
3. **Marts layer:** aggregated views answering the main business questions.

The DAG runs daily (`@daily`) and is fully modular, meaning each stage (extract, transform, load) runs in separate tasks.  
This design improves visibility, allows retries per task, and makes debugging easier.

---

### 3. Data Model
The Data Warehouse uses a star schema with:

- **Dimensions:**  
  `dim_customer`, `dim_product`, `dim_date`, `dim_time`  
- **Facts:**  
  `fact_order_line`, `fact_order_hourly`

The marts schema exposes analytical views such as:
- `v_top_products_by_revenue`
- `v_top_products_by_qty`
- `v_optimal_promo_window`

This setup balances simplicity and scalability. It can easily support more sources or analytical dimensions later (like store or region).

---

### 4. ETL Flow
The ETL pipeline is orchestrated in Airflow with these main steps:

- **Extract:**  
  Pulls data from both PostgreSQL sources (`ecommerce_db1`, `ecommerce_db2`) and fetches exchange rates from a mock API.
  
- **Transform:**  
  Joins orders, order items, and product data. Normalizes currencies to USD, applies data type casting, and removes duplicates.
  
- **Load:**  
  Inserts data into the DW schemas using batch inserts via `psycopg2`. The process is idempotent, meaning running it multiple times doesn’t duplicate records.

All SQL transformations were kept in Python for simplicity, but this design could easily evolve to use dbt or stored procedures later.

---

### 5. Technology Choices
- **PostgreSQL** for both the sources and the DW, due to its reliability and easy integration with Airflow.
- **Airflow LocalExecutor** for orchestration, which provides task-level control and scalability without external dependencies.
- **Python + psycopg2** for data extraction and loading, which keeps the code lightweight and transparent.
- **Docker Compose** to manage the full stack locally in a reproducible way.

The environment simulates a real-world setup with three source databases, one Airflow instance, and clear network isolation.

---

### 6. Business Questions Solved
The marts layer was designed to answer these key questions directly:

- Which products generate the highest **sales volume and revenue**?  
- What is the **best time of day** to run promotions based on historical orders?  

Results from the sample data show:
- *Gaming Mouse* leads both in quantity and revenue.
- Optimal promotion hours cluster around 13–15h.

---

### 7. Lessons and Improvements
The pipeline is intentionally simple but realistic.  
In a real production setup, I would add:
- Data validation and schema checks before loading.  
- Logging to a monitoring layer (e.g., S3 + CloudWatch or ELK).  
- Integration with dbt for better transformation versioning.  
- Unit tests on transformations.

Even without those extras, the current design demonstrates clean separation of layers, reproducibility, and maintainability — which are core data engineering principles.

---

### 8. Summary
The final solution shows a functional and maintainable architecture:
- Clear ETL orchestration in Airflow  
- Scalable dimensional model in PostgreSQL  
- Consistent and auditable data flow  
- Easy to extend for new sources or tools

It’s not over-engineered, but it’s structured with good habits — modular, documented, and ready for production-like scenarios.


