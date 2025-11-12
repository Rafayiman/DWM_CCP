import os
import yaml
import pandas as pd
import requests
from sqlalchemy import create_engine, text
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

BASE_DIR = os.path.dirname(os.path.dirname(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "config.yaml")


def load_config():
    """Load configuration from YAML file with error handling"""
    try:
        if not os.path.exists(CONFIG_PATH):
            raise FileNotFoundError(f"Configuration file not found: {CONFIG_PATH}")
        
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            config = yaml.safe_load(f)
            
        # Validate required configuration sections
        if 'sql_server' not in config:
            raise ValueError("Missing 'sql_server' section in configuration")
            
        logger.info("Configuration loaded successfully")
        return config
        
    except Exception as e:
        logger.error(f"Failed to load configuration: {str(e)}")
        raise


def build_sqlalchemy_url(cfg: dict) -> str:
    """Build SQLAlchemy connection URL with validation"""
    try:
        s = cfg["sql_server"]
        driver = s.get("driver", "ODBC Driver 17 for SQL Server")
        server = s.get("server")
        database = s.get("database")
        user = s.get("username")
        password = s.get("password")
        trusted = s.get("trusted_connection", False)

        if not server or not database:
            raise ValueError("Server and database are required in configuration")

        if trusted:
            # Trusted connection (Windows auth)
            url = f"mssql+pyodbc://{server}/{database}?driver={driver.replace(' ', '+')}&trusted_connection=yes"
        else:
            if not user:
                raise ValueError("Username required when not using trusted connection")
            url = f"mssql+pyodbc://{user}:{password}@{server}/{database}?driver={driver.replace(' ', '+')}"
        
        logger.info(f"Built connection URL for server: {server}, database: {database}")
        return url
        
    except KeyError as e:
        logger.error(f"Missing configuration key: {str(e)}")
        raise
    except Exception as e:
        logger.error(f"Failed to build connection URL: {str(e)}")
        raise


def extract_csv(path: str) -> pd.DataFrame:
    """Extract data from CSV file with error handling"""
    try:
        if not os.path.exists(path):
            raise FileNotFoundError(f"CSV file not found: {path}")
        
        df = pd.read_csv(path)
        logger.info(f"Successfully loaded CSV: {path} ({len(df)} records)")
        return df
        
    except Exception as e:
        logger.error(f"Failed to extract CSV {path}: {str(e)}")
        raise


def extract_parquet(path: str) -> pd.DataFrame:
    """Extract data from Parquet file with error handling"""
    try:
        if not os.path.exists(path):
            raise FileNotFoundError(f"Parquet file not found: {path}")
        
        df = pd.read_parquet(path)
        logger.info(f"Successfully loaded Parquet: {path} ({len(df)} records)")
        return df
        
    except Exception as e:
        logger.error(f"Failed to extract Parquet {path}: {str(e)}")
        raise


def extract_api(url: str, timeout: int = 30) -> pd.DataFrame:
    """Extract data from API with error handling"""
    try:
        logger.info(f"Making API request to: {url}")
        r = requests.get(url, timeout=timeout)
        r.raise_for_status()
        
        data = r.json()
        df = pd.json_normalize(data)
        logger.info(f"Successfully extracted API data: {url} ({len(df)} records)")
        return df
        
    except requests.exceptions.RequestException as e:
        logger.error(f"API request failed for {url}: {str(e)}")
        raise
    except Exception as e:
        logger.error(f"Failed to process API data from {url}: {str(e)}")
        raise


def build_oltp_url(oltp_config: dict) -> str:
    """Build OLTP connection URL"""
    try:
        driver = oltp_config.get("driver", "ODBC Driver 17 for SQL Server")
        server = oltp_config["server"]
        database = oltp_config["database"]
        user = oltp_config.get("username")
        password = oltp_config.get("password")
        trusted = oltp_config.get("trusted_connection", False)

        if not server or not database:
            raise ValueError("Server and database are required in OLTP configuration")

        if trusted:
            url = f"mssql+pyodbc://{server}/{database}?driver={driver.replace(' ', '+')}&trusted_connection=yes"
        else:
            if not user:
                raise ValueError("Username required when not using trusted connection")
            url = f"mssql+pyodbc://{user}:{password}@{server}/{database}?driver={driver.replace(' ', '+')}"
        
        logger.info(f"Built OLTP connection URL for server: {server}, database: {database}")
        return url
        
    except Exception as e:
        logger.error(f"Failed to build OLTP connection URL: {str(e)}")
        raise


def extract_oltp_sales(config: dict, query: str = None, incremental: bool = False) -> pd.DataFrame:
    """Extract sales data from OLTP system"""
    try:
        # Use separate OLTP connection config or fallback to main SQL Server
        oltp_config = config.get('oltp_sales', config['sql_server'])
        oltp_engine = create_engine(build_oltp_url(oltp_config))
        
        # Default query for sales transactions
        if query is None:
            if incremental:
                # Incremental load - last 7 days
                default_query = """
                    SELECT TOP 25
                        CONCAT('OLTP', RIGHT('00000' + CAST(ROW_NUMBER() OVER (ORDER BY NEWID()) as VARCHAR), 5)) as order_id,
                        CAST(DATEADD(day, -ABS(CHECKSUM(NEWID())) % 7, GETDATE()) as DATE) as order_date,
                        CONCAT('CUST', RIGHT('0000' + CAST((ABS(CHECKSUM(NEWID())) % 10) + 1 as VARCHAR), 4)) as customer_id,
                        CONCAT('PROD', RIGHT('000' + CAST((ABS(CHECKSUM(NEWID())) % 5) + 1 as VARCHAR), 3)) as product_id,
                        (ABS(CHECKSUM(NEWID())) % 10) + 1 as qty,
                        CAST((ABS(CHECKSUM(NEWID())) % 500) + 10.0 as DECIMAL(10,2)) as unit_price,
                        'WH1' as warehouse
                    FROM sys.objects
                """
            else:
                # Full load - simulated historical data
                default_query = """
                    SELECT TOP 75
                        CONCAT('OLTP', RIGHT('00000' + CAST(ROW_NUMBER() OVER (ORDER BY NEWID()) as VARCHAR), 5)) as order_id,
                        CAST(DATEADD(day, -ABS(CHECKSUM(NEWID())) % 90, GETDATE()) as DATE) as order_date,
                        CONCAT('CUST', RIGHT('0000' + CAST((ABS(CHECKSUM(NEWID())) % 10) + 1 as VARCHAR), 4)) as customer_id,
                        CONCAT('PROD', RIGHT('000' + CAST((ABS(CHECKSUM(NEWID())) % 5) + 1 as VARCHAR), 3)) as product_id,
                        (ABS(CHECKSUM(NEWID())) % 10) + 1 as qty,
                        CAST((ABS(CHECKSUM(NEWID())) % 500) + 10.0 as DECIMAL(10,2)) as unit_price,
                        'WH1' as warehouse
                    FROM sys.objects
                """
        else:
            default_query = query
        
        # Execute query
        with oltp_engine.connect() as conn:
            df = pd.read_sql(text(default_query), conn)
            
        logger.info(f"Extracted {len(df)} sales records from OLTP system")
        return df
        
    except Exception as e:
        logger.error(f"OLTP sales extraction failed: {str(e)}")
        # Fallback to empty DataFrame to prevent pipeline failure
        logger.warning("Falling back to empty DataFrame for OLTP sales")
        return pd.DataFrame()


def extract_oltp_customers(config: dict, query: str = None, incremental: bool = False) -> pd.DataFrame:
    """Extract customer data from OLTP system"""
    try:
        # Use separate OLTP connection config or fallback to main SQL Server
        oltp_config = config.get('oltp_customers', config['sql_server'])
        oltp_engine = create_engine(build_oltp_url(oltp_config))
        
        # Default query for customer data
        if query is None:
            if incremental:
                # Incremental - new customers only
                default_query = """
                    SELECT TOP 5
                        CONCAT('CUST', RIGHT('0000' + CAST(ROW_NUMBER() OVER (ORDER BY NEWID()) as VARCHAR), 4)) as customer_id,
                        CONCAT('New Customer ', ROW_NUMBER() OVER (ORDER BY NEWID())) as name,
                        'Technology' as industry,
                        'USA' as country,
                        CASE (ABS(CHECKSUM(NEWID())) % 5)
                            WHEN 0 THEN 'CA'
                            WHEN 1 THEN 'TX' 
                            WHEN 2 THEN 'NY'
                            WHEN 3 THEN 'FL'
                            ELSE 'IL'
                        END as state,
                        CONCAT('City ', ROW_NUMBER() OVER (ORDER BY NEWID())) as city,
                        GETDATE() as created_date
                    FROM sys.objects
                """
            else:
                # Full load - all customers
                default_query = """
                    SELECT TOP 15
                        CONCAT('OLTP_CUST', RIGHT('0000' + CAST(ROW_NUMBER() OVER (ORDER BY NEWID()) as VARCHAR), 4)) as customer_id,
                        CONCAT('OLTP Customer ', ROW_NUMBER() OVER (ORDER BY NEWID())) as name,
                        CASE (ABS(CHECKSUM(NEWID())) % 4)
                            WHEN 0 THEN 'Manufacturing'
                            WHEN 1 THEN 'Retail' 
                            WHEN 2 THEN 'Healthcare'
                            ELSE 'Technology'
                        END as industry,
                        'USA' as country,
                        CASE (ABS(CHECKSUM(NEWID())) % 5)
                            WHEN 0 THEN 'CA'
                            WHEN 1 THEN 'TX' 
                            WHEN 2 THEN 'NY'
                            WHEN 3 THEN 'FL'
                            ELSE 'IL'
                        END as state,
                        CONCAT('OLTP City ', ROW_NUMBER() OVER (ORDER BY NEWID())) as city,
                        DATEADD(day, -ABS(CHECKSUM(NEWID())) % 365, GETDATE()) as created_date
                    FROM sys.objects
                """
        else:
            default_query = query
        
        # Execute query
        with oltp_engine.connect() as conn:
            df = pd.read_sql(text(default_query), conn)
            
        logger.info(f"Extracted {len(df)} customers from OLTP system")
        return df
        
    except Exception as e:
        logger.error(f"OLTP customer extraction failed: {str(e)}")
        # Fallback to empty DataFrame to prevent pipeline failure
        logger.warning("Falling back to empty DataFrame for OLTP customers")
        return pd.DataFrame()


def get_engine(config: dict):
    """Get SQLAlchemy engine with error handling"""
    try:
        url = build_sqlalchemy_url(config)
        logger.info(f"Built connection URL for server: {config['sql_server']['server']}, database: {config['sql_server']['database']}")
        
        engine = create_engine(url, fast_executemany=True)
        
        # Test connection
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        
        logger.info("Database engine created and tested successfully")
        return engine
        
    except Exception as e:
        logger.error(f"Failed to create database engine: {str(e)}")
        raise


def load_dimensions(config: dict):
    """Load dimension tables with sample data"""
    engine = get_engine(config)
    
    # Load customers dimension
    customers_path = os.path.join(BASE_DIR, "sample_data", "customers.csv")
    if os.path.exists(customers_path):
        df_customers = pd.read_csv(customers_path)
        # Map to dimension structure
        dim_customers = pd.DataFrame({
            'customer_id': df_customers['customer_id'],
            'name': df_customers['name'],
            'country': df_customers['country'],
            'state': df_customers['state'],
            'city': df_customers['city'],
            'created_date': pd.Timestamp.now()
        })
        
        # Use MERGE-like logic: check existing and only insert new
        with engine.connect() as conn:
            existing = pd.read_sql(
                "SELECT customer_id FROM dw.dim_customer", 
                conn
            )
            if not existing.empty:
                new_customers = dim_customers[~dim_customers['customer_id'].isin(existing['customer_id'])]
            else:
                new_customers = dim_customers
                
            if not new_customers.empty:
                new_customers.to_sql('dim_customer', con=engine, schema='dw', if_exists='append', index=False)
                print(f"Loaded {len(new_customers)} new customers")
    
    # Load products dimension
    products_path = os.path.join(BASE_DIR, "sample_data", "products.csv")
    if os.path.exists(products_path):
        df_products = pd.read_csv(products_path)
        dim_products = pd.DataFrame({
            'product_id': df_products['product_id'],
            'name': df_products['name'],
            'category': df_products['category'],
            'unit_price': df_products['unit_price']
        })
        
        with engine.connect() as conn:
            existing = pd.read_sql(
                "SELECT product_id FROM dw.dim_product", 
                conn
            )
            if not existing.empty:
                new_products = dim_products[~dim_products['product_id'].isin(existing['product_id'])]
            else:
                new_products = dim_products
                
            if not new_products.empty:
                new_products.to_sql('dim_product', con=engine, schema='dw', if_exists='append', index=False)
                print(f"Loaded {len(new_products)} new products")


def get_dimension_keys(config: dict):
    """Get dimension surrogate keys for lookup"""
    engine = get_engine(config)
    
    with engine.connect() as conn:
        customers = pd.read_sql("SELECT customer_key, customer_id FROM dw.dim_customer", conn)
        products = pd.read_sql("SELECT product_key, product_id FROM dw.dim_product", conn)
        
    return {
        'customers': dict(zip(customers['customer_id'], customers['customer_key'])),
        'products': dict(zip(products['product_id'], products['product_key']))
    }


def transform_sales(df: pd.DataFrame, dimension_keys: dict) -> pd.DataFrame:
    """Transform sales data with proper foreign keys"""
    out = pd.DataFrame()
    out["order_id"] = df["order_id"]
    out["date_key"] = pd.to_datetime(df["order_date"]).dt.date.astype(str).str.replace("-", "")
    
    # Map to dimension surrogate keys (integers)
    out["customer_key"] = df["customer_id"].map(dimension_keys['customers']).fillna(0).astype(int)
    out["product_key"] = df["product_id"].map(dimension_keys['products']).fillna(0).astype(int)
    
    out["quantity"] = df["qty"].fillna(0).astype(int)
    out["unit_price"] = df["unit_price"].fillna(0.0).astype(float)
    out["total_amount"] = out["quantity"] * out["unit_price"]
    
    # For warehouse_key, set to NULL for now (no warehouse dimension loaded)
    out["warehouse_key"] = None
    
    return out


def load_to_sqlserver(df: pd.DataFrame, table_name: str, config: dict):
    engine = get_engine(config)
    df.to_sql(table_name, con=engine, schema="dw", if_exists="append", index=False)


def run_etl(source: str = "csv", tables: list = None, validate_only: bool = False, job_id: str = None, oltp_query: str = None, incremental: bool = False):
    """Run ETL process with comprehensive error handling and multiple data sources"""
    start_time = pd.Timestamp.now()
    
    try:
        logger.info(f"🚀 Starting ETL process (Job ID: {job_id})")
        logger.info(f"📂 Source: {source}")
        logger.info(f"🔍 Validate only: {validate_only}")
        logger.info(f"⚡ Incremental: {incremental}")
        
        cfg = load_config()
        sample_dir = cfg.get("etl", {}).get("sample_data_dir", "sample_data")
        
        # Step 1: Load dimensions first (for CSV/Parquet sources)
        if source in ["csv", "parquet"] and not validate_only:
            logger.info("📋 Loading dimension tables...")
            load_dimensions(cfg)
        
        # Step 2: Get dimension lookup keys
        logger.info("🔍 Getting dimension keys...")
        dimension_keys = get_dimension_keys(cfg)
        
        # Step 3: Process fact tables based on source type
        if tables is None or "sales" in tables:
            
            # Route to appropriate extraction method
            if source == "csv":
                sales_path = os.path.join(BASE_DIR, sample_dir, "sales.csv")
                if not os.path.exists(sales_path):
                    logger.warning(f"❌ Sales file not found at {sales_path}")
                    return
                logger.info(f"📊 Processing CSV sales data from {sales_path}")
                df = extract_csv(sales_path)
                
            elif source == "parquet":
                sales_path = os.path.join(BASE_DIR, sample_dir, "sales.parquet")
                if not os.path.exists(sales_path):
                    logger.warning(f"❌ Sales parquet file not found at {sales_path}")
                    return
                logger.info(f"📊 Processing Parquet sales data from {sales_path}")
                df = extract_parquet(sales_path)
                
            elif source == "api":
                api_url = cfg.get("etl", {}).get("api_url", "https://jsonplaceholder.typicode.com/posts")
                logger.info(f"📊 Processing API data from {api_url}")
                df = extract_api(api_url)
                # Transform API data to sales format (mock transformation)
                df = df.head(10).copy()  # Limit for demo
                df['order_id'] = 'API' + df.index.astype(str).str.zfill(5)
                df['order_date'] = pd.Timestamp.now().date()
                df['customer_id'] = 'CUST000' + ((df.index % 10) + 1).astype(str)
                df['product_id'] = 'PROD00' + ((df.index % 5) + 1).astype(str)
                df['qty'] = (df.index % 10) + 1
                df['unit_price'] = (df.index + 1) * 10.0
                df = df[['order_id', 'order_date', 'customer_id', 'product_id', 'qty', 'unit_price']]
                
            elif source == "oltp_sales":
                logger.info(f"📊 Processing OLTP sales data (incremental: {incremental})")
                df = extract_oltp_sales(cfg, query=oltp_query, incremental=incremental)
                if df.empty:
                    logger.warning("⚠️ No data returned from OLTP sales extraction")
                    return
                    
            elif source == "oltp_customers":
                logger.info(f"📊 Processing OLTP customer data (incremental: {incremental})")
                df = extract_oltp_customers(cfg, query=oltp_query, incremental=incremental)
                if df.empty:
                    logger.warning("⚠️ No data returned from OLTP customer extraction")
                    return
                
                # Load customer dimension directly for OLTP customers
                if not validate_only:
                    # Check for existing customers and only insert new ones
                    engine = get_engine(cfg)
                    with engine.connect() as conn:
                        existing_customers = pd.read_sql("SELECT customer_id FROM dw.dim_customer", conn)
                        if not existing_customers.empty:
                            new_customers = df[~df['customer_id'].isin(existing_customers['customer_id'])]
                        else:
                            new_customers = df
                            
                        if not new_customers.empty:
                            new_customers.to_sql('dim_customer', con=engine, schema='dw', if_exists='append', index=False)
                            logger.info(f"✅ Loaded {len(new_customers)} new customers from OLTP")
                        else:
                            logger.info("ℹ️ No new customers to load")
                
                duration = (pd.Timestamp.now() - start_time).total_seconds()
                logger.info(f"🎉 OLTP customer ETL completed successfully in {duration:.2f} seconds!")
                return  # Exit for customer-only processing
                
            else:
                raise ValueError(f"Unknown source type: {source}")
            
            if df.empty:
                logger.warning(f"⚠️ Empty {source} data")
                return
                
            # Transform to fact sales format
            fact_sales = transform_sales(df, dimension_keys)
            
            # Data quality checks
            unmapped_customers = fact_sales[fact_sales['customer_key'] == 0]
            unmapped_products = fact_sales[fact_sales['product_key'] == 0]
            
            if not unmapped_customers.empty:
                logger.warning(f"⚠️ {len(unmapped_customers)} records with unmapped customers")
            if not unmapped_products.empty:
                logger.warning(f"⚠️ {len(unmapped_products)} records with unmapped products")
            
            # Load fact table (unless validate only)
            if not validate_only:
                load_to_sqlserver(fact_sales, "fact_sales", cfg)
                logger.info(f"✅ Loaded {len(fact_sales)} records to fact_sales from {source}")
            else:
                logger.info(f"✅ Validation complete: {len(fact_sales)} records ready to load from {source}")
                
        duration = (pd.Timestamp.now() - start_time).total_seconds()
        logger.info(f"🎉 ETL process completed successfully in {duration:.2f} seconds!")
        
    except Exception as e:
        duration = (pd.Timestamp.now() - start_time).total_seconds()
        logger.error(f"💥 ETL process failed after {duration:.2f} seconds: {str(e)}")
        raise Exception(f"ETL failed: {str(e)}")