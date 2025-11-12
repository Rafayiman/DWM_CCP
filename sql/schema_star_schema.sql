/* Star Schema DDL for SQL Server (DW schema)
   - Dimensions: dim_date, dim_customer, dim_product, dim_location, dim_supplier
   - Facts: fact_sales, fact_inventory, fact_shipments
   Run these scripts in order. Adjust types and sizes to your real data.
*/

IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = 'dw')
    EXEC('CREATE SCHEMA dw');

-- Dimension: Date (use for join keys)
CREATE TABLE dw.dim_date (
    date_key CHAR(8) NOT NULL PRIMARY KEY, -- YYYYMMDD
    full_date DATE NOT NULL,
    year INT NOT NULL,
    quarter TINYINT NOT NULL,
    month TINYINT NOT NULL,
    day TINYINT NOT NULL,
    day_of_week TINYINT NOT NULL,
    is_weekend BIT NOT NULL
);

-- Dimension: Customer
CREATE TABLE dw.dim_customer (
    customer_key INT IDENTITY(1,1) PRIMARY KEY,
    customer_id NVARCHAR(100) NOT NULL UNIQUE,
    name NVARCHAR(256),
    industry NVARCHAR(128),
    country NVARCHAR(100),
    state NVARCHAR(100),
    city NVARCHAR(100),
    postal_code NVARCHAR(20),
    created_date DATETIME2
);

-- Dimension: Product
CREATE TABLE dw.dim_product (
    product_key INT IDENTITY(1,1) PRIMARY KEY,
    product_id NVARCHAR(100) NOT NULL UNIQUE,
    name NVARCHAR(256),
    category NVARCHAR(128),
    subcategory NVARCHAR(128),
    unit_price DECIMAL(18,4)
);

-- Dimension: Location / Warehouse
CREATE TABLE dw.dim_location (
    location_key INT IDENTITY(1,1) PRIMARY KEY,
    location_id NVARCHAR(100) NOT NULL UNIQUE,
    name NVARCHAR(256),
    address NVARCHAR(512),
    country NVARCHAR(100),
    state NVARCHAR(100),
    city NVARCHAR(100)
);

-- Dimension: Supplier
CREATE TABLE dw.dim_supplier (
    supplier_key INT IDENTITY(1,1) PRIMARY KEY,
    supplier_id NVARCHAR(100) NOT NULL UNIQUE,
    name NVARCHAR(256),
    contact NVARCHAR(256)
);

-- Fact: Sales
CREATE TABLE dw.fact_sales (
    sale_key BIGINT IDENTITY(1,1) PRIMARY KEY,
    order_id NVARCHAR(100),
    date_key CHAR(8) NOT NULL,
    customer_key INT NULL,
    product_key INT NULL,
    quantity INT,
    unit_price DECIMAL(18,4),
    total_amount DECIMAL(18,4),
    warehouse_key INT NULL,
    created_at DATETIME2 DEFAULT SYSUTCDATETIME(),
    INDEX IX_fact_sales_date NONCLUSTERED (date_key),
    INDEX IX_fact_sales_customer NONCLUSTERED (customer_key)
);

-- Fact: Inventory movements
CREATE TABLE dw.fact_inventory (
    inventory_key BIGINT IDENTITY(1,1) PRIMARY KEY,
    product_key INT,
    location_key INT,
    date_key CHAR(8),
    quantity_change INT,
    reason NVARCHAR(256)
);

-- Fact: Shipments
CREATE TABLE dw.fact_shipments (
    shipment_key BIGINT IDENTITY(1,1) PRIMARY KEY,
    shipment_id NVARCHAR(100),
    order_id NVARCHAR(100),
    ship_date_key CHAR(8),
    carrier NVARCHAR(128),
    tracking_number NVARCHAR(128),
    shipment_cost DECIMAL(18,4)
);

-- Indexing and partitioning notes:
-- For very large fact tables, consider partitioning on date_key and create appropriate clustered indexes.
-- For dimensions, implement SCD Type 2 if historical tracking of attribute changes is required.