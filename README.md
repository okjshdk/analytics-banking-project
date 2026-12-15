# End-to-end Batch Pipeline Banking Project |  Data Engineer

## 1. Tổng quan

Dự án xây dựng nền tảng Data Engineering phục vụ thu thập, xử lý, tích hợp và phân tích dữ liệu ngân hàng từ ba hệ thống nguồn: Core Banking, CRM và CMS.

Hệ thống sử dụng Python và Apache Airflow để xây dựng, điều phối Data Ingestion Pipeline; PostgreSQL làm Data Warehouse; dbt thực hiện Data Transformation theo kiến trúc Medallion Architecture gồm ba tầng Bronze, Silver và Gold.

Dữ liệu sau khi được xử lý và mô hình hóa được khai thác bằng Power BI để xây dựng các dashboard, hỗ trợ ban lãnh đạo theo dõi hiệu quả hoạt động giao dịch và tình hình phát triển khách hàng.

## 2. Mục tiêu

- Xây dựng Data Warehouse tập trung, tích hợp dữ liệu từ ba hệ thống Core Banking, CRM và CMS.
- Xây dựng Data Ingestion Pipeline tự động, hỗ trợ Full Load, Incremental Load và xử lý dữ liệu đến trễ.
- Triển khai Medallion Architecture (Bronze, Silver, Gold) nhằm đảm bảo dữ liệu được lưu trữ, xử lý và chuẩn hóa theo từng tầng.
- Đảm bảo chất lượng dữ liệu thông qua Data Validation, Deduplication, Dead Letter Queue và Data Reconciliation.
- Xây dựng mô hình dữ liệu Star Schema, quản lý lịch sử thay đổi bằng SCD Type 1 và SCD Type 2.
- Tự động hóa và điều phối toàn bộ Data Pipeline bằng Apache Airflow.
- Xây dựng các dashboard Power BI phục vụ theo dõi hiệu quả giao dịch, hoạt động tương tác và tăng trưởng khách hàng.
- Cung cấp dữ liệu đáng tin cậy, hỗ trợ ban lãnh đạo phân tích và đưa ra quyết định kinh doanh.

## 3. Kiến trúc hệ thống
https://github.com/okjshdk/analytics-banking-project/blob/main/architecture.png

- Data Sources: Thu thập dữ liệu từ Core Banking, CRM và CMS.
- Bronze Layer: Python thực hiện Extract & Load dữ liệu thô vào PostgreSQL.
- Silver Layer: dbt thực hiện làm sạch, chuẩn hóa, kiểm tra chất lượng, loại bỏ trùng lặp và tích hợp dữ liệu.
- Gold Layer: dbt xây dựng các Fact Table và Dimension Table theo mô hình Star Schema.
- Orchestration: Apache Airflow tự động điều phối Ingestion và Transformation Pipeline.
- Visualization: Power BI kết nối Data Warehouse, xây dựng Measures và trực quan hóa dữ liệu


## 4. Công nghệ sử dụng
- Python:	Data Ingestion
- Apache Airflow:	Workflow Orchestration
- PostgreSQL: Data Source and	Data Warehouse
- dbt:	Data Transformation
- Power BI:	Data Visualization

## 5. Data Engineering

- Data Ingestion: Metadata-driven Pipeline, Full/Incremental Load, Watermark, Overlap Window, Bulk Loading (PostgreSQL COPY), Staging Table, UPSERT.

- Data Processing: Data Cleaning, Standardization, Validation, Deduplication, Multi-source Integration, Hash-based Change Detection.

- Data Modeling: Dimensional Modeling (Star Schema), Fact & Dimension Design, Surrogate Key Generation, SCD Type 1 & 2.

- Data Quality: Valid/Invalid Classification, Dead Letter Queue (DLQ), dbt Tests, Data Reconciliation.

- Pipeline Management: Apache Airflow Orchestration, Transaction Management, Batch Processing, Audit Logging, Data Lineage.

## 6. Dashboard & Business Analytics

- Transaction Performance Overview
- Card Transaction Performance Overview
- Customer Interaction Analytics
- Customer Growth Overview

## 7. Project Structure
banking-data-warehouse/
│
├── ingest/                 
│   ├── source_config.py
│   ├── connection.py
│   ├── metadata_manager.py
│   ├── extract.py
│   ├── load.py
│   ├── pipeline.py
│   └── main.py               
│
├── dbt_dwh/
│   ├── models/
│   │   ├── staging/
│   │   ├── silver/
│   │   ├── dlq/
│   │   └── gold/
│   │       ├── dimensions/
│   │       └── facts/
│   └── dbt_project.yml
│             
├── requirements.txt
└── README.md
