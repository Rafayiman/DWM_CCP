import os
import yaml
import pandas as pd
from sqlalchemy import create_engine, text
import logging
import time
from typing import Dict, List, Any, Optional, Protocol
from enum import Enum
from dataclasses import dataclass

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Data source types
class DataSourceType(Enum):
    CSV = "csv"
    API_BULK = "api_bulk"
    API_INDIVIDUAL = "api_individual"

# Data result structure
@dataclass
class ETLResult:
    success: bool
    records_processed: Dict[str, int]  # table_name -> count
    records_skipped: Dict[str, int]    # table_name -> count (duplicates)
    duration_seconds: float
    errors: List[str] = None

# Job status tracking
@dataclass
class ETLJobStatus:
    job_id: str
    status: str  # "running", "completed", "failed"
    source: str
    started_at: float
    completed_at: Optional[float] = None
    records_processed: Optional[Dict[str, int]] = None
    records_skipped: Optional[Dict[str, int]] = None
    duration_seconds: Optional[float] = None
    errors: Optional[List[str]] = None
    validate_only: bool = False

# Data source interface
class DataSource(Protocol):
    def extract_data(self) -> Dict[str, List[Dict[str, Any]]]:
        """Extract data and return dict with table_name -> list of records"""
        ...
    
    def get_source_name(self) -> str:
        """Get source identifier for logging"""
        ...

# Simple in-memory cache to track recent ETL jobs (used by pipeline class)
_recent_etl_jobs = {}

# Job status tracking - stores job_id -> ETLJobStatus
_etl_job_statuses: Dict[str, ETLJobStatus] = {}
_last_etl_job_id: Optional[str] = None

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

# ========================================================================
# Job Status Management
# ========================================================================

def get_job_status(job_id: str) -> Optional[ETLJobStatus]:
    """Get status of a specific ETL job"""
    return _etl_job_statuses.get(job_id)

def get_last_job_status() -> Optional[ETLJobStatus]:
    """Get status of the last ETL job"""
    if _last_etl_job_id:
        return _etl_job_statuses.get(_last_etl_job_id)
    return None

def get_all_job_statuses() -> Dict[str, ETLJobStatus]:
    """Get all ETL job statuses"""
    return _etl_job_statuses.copy()

def _update_job_status(job_id: str, status: str, **kwargs):
    """Update job status (internal use)"""
    global _last_etl_job_id
    
    if job_id in _etl_job_statuses:
        job_status = _etl_job_statuses[job_id]
        job_status.status = status
        for key, value in kwargs.items():
            if hasattr(job_status, key):
                setattr(job_status, key, value)
    
    _last_etl_job_id = job_id

def _create_job_status(job_id: str, source: str, validate_only: bool = False) -> ETLJobStatus:
    """Create new job status (internal use)"""
    global _last_etl_job_id
    
    job_status = ETLJobStatus(
        job_id=job_id,
        status="running",
        source=source,
        started_at=time.time(),
        validate_only=validate_only
    )
    _etl_job_statuses[job_id] = job_status
    _last_etl_job_id = job_id
    
    # Keep only last 50 jobs to prevent memory bloat
    if len(_etl_job_statuses) > 50:
        oldest_jobs = sorted(_etl_job_statuses.keys(), 
                           key=lambda k: _etl_job_statuses[k].started_at)[:10]
        for old_job_id in oldest_jobs:
            del _etl_job_statuses[old_job_id]
    
    return job_status

# ========================================================================
# Data Source Handlers
# ========================================================================

class CSVDataSource:
    """Handle CSV file data extraction"""
    
    def __init__(self, base_dir: str, sample_dir: str = "sample_data"):
        self.base_dir = base_dir
        self.sample_dir = sample_dir
        self.data_path = os.path.join(base_dir, sample_dir)
    
    def extract_data(self) -> Dict[str, List[Dict[str, Any]]]:
        """Extract data from CSV files"""
        data = {}
        
        # Extract customers
        customers_path = os.path.join(self.data_path, "customers.csv")
        if os.path.exists(customers_path):
            df = pd.read_csv(customers_path)
            data["customers"] = df.to_dict('records')
            logger.info(f"📁 Loaded {len(df)} customers from CSV")
        
        # Extract products
        products_path = os.path.join(self.data_path, "products.csv")
        if os.path.exists(products_path):
            df = pd.read_csv(products_path)
            data["products"] = df.to_dict('records')
            logger.info(f"📁 Loaded {len(df)} products from CSV")
        
        # Extract sales
        sales_path = os.path.join(self.data_path, "sales.csv")
        if os.path.exists(sales_path):
            df = pd.read_csv(sales_path)
            data["sales"] = df.to_dict('records')
            logger.info(f"📁 Loaded {len(df)} sales from CSV")
        
        return data
    
    def get_source_name(self) -> str:
        return f"CSV files in {self.sample_dir}"


class APIBulkDataSource:
    """Handle bulk API data extraction (all data in one call)"""
    
    def __init__(self, api_url: str):
        self.api_url = api_url
        # Import here to avoid circular import
        from etl_app.data_api import fetch_customers, fetch_products, fetch_sales
        self.fetch_customers = fetch_customers
        self.fetch_products = fetch_products  
        self.fetch_sales = fetch_sales
    
    def extract_data(self) -> Dict[str, List[Dict[str, Any]]]:
        """Extract data from bulk API endpoints"""
        data = {}
        
        try:
            # Extract customers
            customers = self.fetch_customers()
            if customers:
                data["customers"] = customers
                logger.info(f"🔗 Loaded {len(customers)} customers from API")
            
            # Extract products
            products = self.fetch_products()
            if products:
                data["products"] = products
                logger.info(f"🔗 Loaded {len(products)} products from API")
            
            # Extract sales
            sales = self.fetch_sales()
            if sales:
                data["sales"] = sales
                logger.info(f"🔗 Loaded {len(sales)} sales from API")
                
        except Exception as e:
            logger.error(f"❌ Error extracting from API: {e}")
            raise
        
        return data
    
    def get_source_name(self) -> str:
        return f"Bulk API from {self.api_url}"


class APIIndividualDataSource:
    """Handle individual API endpoint data extraction"""
    
    def __init__(self, endpoint_url: str, data_type: str):
        self.endpoint_url = endpoint_url
        self.data_type = data_type  # "customers", "products", or "sales"
        # Import here to avoid circular import
        from etl_app.data_api import fetch_customers, fetch_products, fetch_sales
        self.fetch_functions = {
            "customers": fetch_customers,
            "products": fetch_products,
            "sales": fetch_sales
        }
    
    def extract_data(self) -> Dict[str, List[Dict[str, Any]]]:
        """Extract data from individual API endpoint"""
        data = {}
        
        try:
            if self.data_type in self.fetch_functions:
                records = self.fetch_functions[self.data_type]()
                if records:
                    data[self.data_type] = records
                    logger.info(f"🔗 Loaded {len(records)} {self.data_type} from individual API")
            else:
                logger.warning(f"⚠️ Unknown data type: {self.data_type}")
                
        except Exception as e:
            logger.error(f"❌ Error extracting {self.data_type} from API: {e}")
            raise
        
        return data
    
    def get_source_name(self) -> str:
        return f"Individual API endpoint for {self.data_type}"


# ========================================================================
# ETL Pipeline Class  
# ========================================================================

class ETLPipeline:
    """Main ETL Pipeline that orchestrates the entire process"""
    
    def __init__(self, config: dict):
        self.config = config
        self.engine = None
        self._job_cache = {}  # For duplicate job detection
    
    def _get_engine(self):
        """Lazy load database engine"""
        if self.engine is None:
            self.engine = get_engine(self.config)
        return self.engine
    
    def _check_duplicate_job(self, source_name: str, cooldown_seconds: int = 30) -> bool:
        """Check if the same job was run recently"""
        current_time = time.time()
        
        if source_name in self._job_cache:
            last_run = self._job_cache[source_name]
            time_since_last = current_time - last_run
            
            if time_since_last < cooldown_seconds:
                logger.warning(f"🚫 Duplicate job detected for {source_name} (ran {time_since_last:.1f}s ago)")
                return True
        
        self._job_cache[source_name] = current_time
        return False
    
    def _filter_duplicates(self, data: Dict[str, List[Dict[str, Any]]]) -> Dict[str, List[Dict[str, Any]]]:
        """Filter out duplicate records across all tables"""
        # Import here to avoid circular import
        from etl_app.data_api import filter_new_records
        
        filtered_data = {}
        
        for table_name, records in data.items():
            if not records:
                continue
                
            # Define ID columns for each table
            id_columns = {
                "customers": "customer_id",
                "products": "product_id", 
                "sales": "order_id"
            }
            
            if table_name in id_columns:
                id_column = id_columns[table_name]
                # Map table names to database table names
                db_table_mapping = {
                    "customers": "customer",
                    "products": "product",
                    "sales": "sales"
                }
                db_table = db_table_mapping.get(table_name, table_name)
                
                filtered_records = filter_new_records(records, db_table, id_column)
                filtered_data[table_name] = filtered_records
                
                skipped_count = len(records) - len(filtered_records)
                if skipped_count > 0:
                    logger.info(f"🔄 {table_name}: Keeping {len(filtered_records)} new, skipping {skipped_count} duplicates")
                else:
                    logger.info(f"✅ {table_name}: All {len(filtered_records)} records are new")
            else:
                logger.warning(f"⚠️ No ID column defined for {table_name}, keeping all records")
                filtered_data[table_name] = records
        
        return filtered_data
    
    def run(self, data_source: DataSource, validate_only: bool = False) -> ETLResult:
        """Run the complete ETL pipeline"""
        start_time = time.time()
        source_name = data_source.get_source_name()
        
        try:
            logger.info(f"🚀 Starting ETL pipeline for: {source_name}")
            logger.info(f"🔍 Validation mode: {validate_only}")
            
            # Check for duplicate jobs
            if not validate_only and self._check_duplicate_job(source_name):
                return ETLResult(
                    success=False,
                    records_processed={},
                    records_skipped={},
                    duration_seconds=time.time() - start_time,
                    errors=["Duplicate job detected"]
                )
            
            # Step 1: Extract data
            logger.info("📤 Starting data extraction...")
            raw_data = data_source.extract_data()
            
            if not raw_data:
                logger.warning("⚠️ No data extracted from source")
                return ETLResult(
                    success=True,
                    records_processed={},
                    records_skipped={},
                    duration_seconds=time.time() - start_time
                )
            
            # Step 2: Filter duplicates
            logger.info("🔍 Filtering duplicate records...")
            filtered_data = self._filter_duplicates(raw_data)
            
            # Step 3: Transform and load data
            records_processed = {}
            records_skipped = {}
            
            # Define processing order: dimensions first, then facts
            processing_order = ["customers", "products", "sales"]
            
            # Process tables in the correct order
            for table_name in processing_order:
                if table_name not in filtered_data:
                    continue
                    
                records = filtered_data[table_name]
                
                if not records:
                    logger.info(f"ℹ️ No new {table_name} records to process")
                    records_skipped[table_name] = len(raw_data.get(table_name, []))
                    continue
                
                logger.info(f"🔄 Processing {len(records)} {table_name} records...")
                
                if not validate_only:
                    processed_count = self._process_table_data(table_name, records)
                    records_processed[table_name] = processed_count
                    
                    # Calculate skipped records
                    original_count = len(raw_data.get(table_name, []))
                    records_skipped[table_name] = original_count - processed_count
                else:
                    logger.info(f"✅ Validation: {len(records)} {table_name} records ready for loading")
                    records_processed[table_name] = len(records)
                    records_skipped[table_name] = 0
            
            duration = time.time() - start_time
            logger.info(f"🎉 ETL pipeline completed successfully in {duration:.2f} seconds!")
            
            return ETLResult(
                success=True,
                records_processed=records_processed,
                records_skipped=records_skipped,
                duration_seconds=duration
            )
            
        except Exception as e:
            duration = time.time() - start_time
            error_msg = f"ETL pipeline failed: {str(e)}"
            logger.error(f"💥 {error_msg} (after {duration:.2f} seconds)")
            
            return ETLResult(
                success=False,
                records_processed={},
                records_skipped={},
                duration_seconds=duration,
                errors=[error_msg]
            )
    
    def _process_table_data(self, table_name: str, records: List[Dict[str, Any]]) -> int:
        """Process data for a specific table"""
        if not records:
            return 0
            
        df = pd.DataFrame(records)
        
        if table_name == "customers":
            transformed_df = transform_customers(df)
            load_to_sqlserver(transformed_df, "dim_customer", self.config)
            
        elif table_name == "products":
            transformed_df = transform_products(df) 
            load_to_sqlserver(transformed_df, "dim_product", self.config)
            
        elif table_name == "sales":
            # Extract dates from raw source data BEFORE transformation
            unique_dates = extract_dates_from_sales(df)
            if unique_dates:
                # Populate missing dates in dim_date before transformation/loading
                populate_date_dimension(unique_dates, self.config)
            
            # Need dimension keys for sales transformation
            dimension_keys = get_dimension_keys(self.config)
            transformed_df = transform_sales(df, dimension_keys)
            load_to_sqlserver(transformed_df, "fact_sales", self.config)
            
        else:
            logger.warning(f"⚠️ Unknown table type: {table_name}")
            return 0
        
        return len(records)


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


def populate_date_dimension(date_keys: set, config: dict):
    """
    Populate dim_date table with required dates if they don't exist
    
    Args:
        date_keys: Set of date keys in YYYYMMDD format that need to exist
        config: Database configuration
    """
    try:
        if not date_keys:
            return
        
        engine = get_engine(config)
        
        # Get existing date keys
        with engine.connect() as conn:
            existing_dates = pd.read_sql("SELECT date_key FROM dw.dim_date", conn)
            existing_keys = set(existing_dates['date_key'].values) if not existing_dates.empty else set()
        
        # Find missing dates
        missing_keys = date_keys - existing_keys
        
        if not missing_keys:
            logger.info(f"✅ All {len(date_keys)} required dates already exist in dim_date")
            return
        
        logger.info(f"📅 Populating {len(missing_keys)} new dates in dim_date table")
        
        # Create date dimension rows
        date_rows = []
        for date_key in missing_keys:
            try:
                # Parse YYYYMMDD format
                date_str = str(date_key)
                year = int(date_str[0:4])
                month = int(date_str[4:6])
                day = int(date_str[6:8])
                
                full_date = pd.Timestamp(year=year, month=month, day=day)
                
                date_rows.append({
                    'date_key': date_key,
                    'full_date': full_date,
                    'year': full_date.year,
                    'quarter': (full_date.month - 1) // 3 + 1,
                    'month': full_date.month,
                    'day': full_date.day,
                    'day_of_week': full_date.dayofweek + 1,  # 1=Monday, 7=Sunday
                    'is_weekend': 1 if full_date.dayofweek >= 5 else 0
                })
            except Exception as e:
                logger.warning(f"⚠️ Could not parse date key {date_key}: {e}")
                continue
        
        if date_rows:
            df = pd.DataFrame(date_rows)
            load_to_sqlserver(df, "dim_date", config)
            logger.info(f"✅ Successfully populated {len(date_rows)} dates")
        
    except Exception as e:
        logger.error(f"❌ Error populating date dimension: {e}")
        raise


def extract_dates_from_sales(df: pd.DataFrame) -> set:
    """
    Extract unique dates from sales data (works with both CSV and API sources)
    
    Args:
        df: Raw sales DataFrame from CSV or API
        
    Returns:
        Set of date keys in YYYYMMDD format
    """
    try:
        if df.empty:
            return set()
        
        date_keys = set()
        
        # Check if date_key already exists (from API)
        if "date_key" in df.columns:
            # Already in YYYYMMDD format from API (could be string or int)
            # Convert to string and strip whitespace
            date_keys = set(df["date_key"].astype(str).str.strip().unique())
            logger.info(f"📅 Extracted {len(date_keys)} unique date keys from 'date_key' column (API source)")
            logger.info(f"   Date keys: {sorted(date_keys)}")
        else:
            # Look for date columns (from CSV or other sources)
            date_column = None
            possible_date_cols = ["order_date", "sale_date", "date", "transaction_date"]
            
            for col in possible_date_cols:
                if col in df.columns:
                    date_column = col
                    break
            
            if date_column:
                try:
                    # Parse dates and convert to YYYYMMDD format
                    dates = pd.to_datetime(df[date_column], errors='coerce')
                    # Remove NaT values
                    dates = dates.dropna()
                    if not dates.empty:
                        date_keys = set(dates.dt.strftime("%Y%m%d").unique())
                        logger.info(f"📅 Extracted {len(date_keys)} unique dates from '{date_column}' column (CSV/database source)")
                        logger.info(f"   Date keys: {sorted(date_keys)}")
                    else:
                        logger.warning(f"⚠️ No valid dates found in '{date_column}' column")
                except Exception as e:
                    logger.warning(f"⚠️ Could not parse dates from '{date_column}': {e}")
            else:
                logger.warning("⚠️ No date column found in sales data")
                logger.warning(f"   Available columns: {list(df.columns)}")
        
        return date_keys
        
    except Exception as e:
        logger.error(f"❌ Error extracting dates from sales: {e}")
        return set()


def transform_customers(df: pd.DataFrame) -> pd.DataFrame:
    """Transform customer data for warehouse loading with enhanced validation"""
    try:
        if df.empty:
            logger.warning("⚠️ Empty customer DataFrame provided for transformation")
            return pd.DataFrame()
            
        out = pd.DataFrame()
        
        # Required fields with validation
        if "customer_id" not in df.columns:
            raise ValueError("customer_id column is required for customer transformation")
        out["customer_id"] = df["customer_id"].astype(str)
        
        if "name" not in df.columns:
            raise ValueError("name column is required for customer transformation") 
        out["name"] = df["name"].astype(str)
        
        # Optional fields with defaults
        out["industry"] = df.get("industry", "Unknown").fillna("Unknown").astype(str)
        out["country"] = df.get("country", "Unknown").fillna("Unknown").astype(str)
        out["state"] = df.get("state", "").fillna("").astype(str)
        out["city"] = df.get("city", "").fillna("").astype(str)
        out["postal_code"] = df.get("postal_code", "").fillna("").astype(str)
        out["created_date"] = pd.Timestamp.now()
        
        logger.info(f"✅ Transformed {len(out)} customer records")
        return out
        
    except Exception as e:
        logger.error(f"❌ Error transforming customers: {e}")
        logger.error(f"Available columns: {list(df.columns) if not df.empty else 'Empty DataFrame'}")
        raise


def transform_products(df: pd.DataFrame) -> pd.DataFrame:
    """Transform product data for warehouse loading with enhanced validation"""
    try:
        if df.empty:
            logger.warning("⚠️ Empty product DataFrame provided for transformation")
            return pd.DataFrame()
            
        out = pd.DataFrame()
        
        # Required fields with validation
        if "product_id" not in df.columns:
            raise ValueError("product_id column is required for product transformation")
        out["product_id"] = df["product_id"].astype(str)
        
        if "name" not in df.columns:
            raise ValueError("name column is required for product transformation")
        out["name"] = df["name"].astype(str)
        
        # Optional fields with defaults and type conversion
        out["category"] = df.get("category", "Unknown").fillna("Unknown").astype(str)
        
        # Handle unit_price with proper numeric conversion
        if "unit_price" in df.columns:
            out["unit_price"] = pd.to_numeric(df["unit_price"], errors='coerce').fillna(0.0)
        else:
            out["unit_price"] = 0.0
            
        # Add subcategory if available
        if "subcategory" in df.columns:
            out["subcategory"] = df["subcategory"].fillna("").astype(str)
        else:
            out["subcategory"] = ""
        
        logger.info(f"✅ Transformed {len(out)} product records")
        return out
        
    except Exception as e:
        logger.error(f"❌ Error transforming products: {e}")
        logger.error(f"Available columns: {list(df.columns) if not df.empty else 'Empty DataFrame'}")
        raise


def transform_sales(df: pd.DataFrame, dimension_keys: dict) -> pd.DataFrame:
    """Transform sales data with enhanced validation and flexible key mapping"""
    try:
        if df.empty:
            logger.warning("⚠️ Empty sales DataFrame provided for transformation")
            return pd.DataFrame()
            
        out = pd.DataFrame()
        
        # Required: order_id
        if "order_id" not in df.columns:
            raise ValueError("order_id column is required for sales transformation")
        out["order_id"] = df["order_id"].astype(str)
        
        # Handle date transformation with multiple possible formats
        if "date_key" in df.columns:
            # Already formatted date key from API (e.g., "20251121" or 20251121)
            # Convert to string and ensure proper format
            out["date_key"] = df["date_key"].astype(str).str.strip()
            logger.info(f"📅 Using 'date_key' column from API (already in YYYYMMDD format)")
        else:
            # Look for various date column names (CSV sources)
            date_column = None
            possible_date_cols = ["order_date", "sale_date", "date", "transaction_date"]
            for col in possible_date_cols:
                if col in df.columns:
                    date_column = col
                    break
            
            if date_column:
                try:
                    # Convert to YYYYMMDD format from date string
                    dates = pd.to_datetime(df[date_column])
                    out["date_key"] = dates.dt.strftime("%Y%m%d")
                    logger.info(f"📅 Converted '{date_column}' column to date_key (YYYYMMDD format)")
                except Exception as e:
                    logger.warning(f"⚠️ Could not parse dates from {date_column}: {e}, using current date")
                    out["date_key"] = pd.Timestamp.now().strftime("%Y%m%d")
            else:
                logger.warning("⚠️ No date column found, using current date")
                out["date_key"] = pd.Timestamp.now().strftime("%Y%m%d")
        
        # Handle customer and product keys - prefer natural keys for mapping
        # Priority: customer_id/product_id (natural keys) > customer_key/product_key (surrogate keys)
        
        if "customer_id" in df.columns and "product_id" in df.columns:
            # Map from natural IDs to warehouse surrogate keys (preferred method)
            out["customer_key"] = df["customer_id"].map(dimension_keys.get('customers', {})).fillna(0).astype(int)
            out["product_key"] = df["product_id"].map(dimension_keys.get('products', {})).fillna(0).astype(int)
            logger.info("📌 Mapping customer_id and product_id to warehouse keys (natural key mapping)")
            
        elif "customer_key" in df.columns and "product_key" in df.columns:
            # Direct keys - validate they exist in dimension tables
            out["customer_key"] = pd.to_numeric(df["customer_key"], errors='coerce').fillna(0).astype(int)
            out["product_key"] = pd.to_numeric(df["product_key"], errors='coerce').fillna(0).astype(int)
            logger.warning("⚠️ Using customer_key and product_key directly (may cause FK errors if not from same warehouse)")
            
        else:
            # Fallback: try to map whatever we have
            if "customer_id" in df.columns:
                out["customer_key"] = df["customer_id"].map(dimension_keys.get('customers', {})).fillna(0).astype(int)
            else:
                logger.warning("⚠️ No customer_id found, setting customer_key to 0")
                out["customer_key"] = 0
                
            if "product_id" in df.columns:
                out["product_key"] = df["product_id"].map(dimension_keys.get('products', {})).fillna(0).astype(int)
            else:
                logger.warning("⚠️ No product_id found, setting product_key to 0")
                out["product_key"] = 0
        
        # Handle quantity with multiple possible column names
        quantity_col = None
        for col in ["quantity", "qty"]:
            if col in df.columns:
                quantity_col = col
                break
        
        if quantity_col:
            out["quantity"] = pd.to_numeric(df[quantity_col], errors='coerce').fillna(1).astype(int)
        else:
            logger.warning("⚠️ No quantity column found, defaulting to 1")
            out["quantity"] = 1
        
        # Handle unit price
        if "unit_price" in df.columns:
            out["unit_price"] = pd.to_numeric(df["unit_price"], errors='coerce').fillna(0.0)
        else:
            logger.warning("⚠️ No unit_price column found, defaulting to 0.0")
            out["unit_price"] = 0.0
        
        # Calculate or use total_amount
        if "total_amount" in df.columns:
            out["total_amount"] = pd.to_numeric(df["total_amount"], errors='coerce').fillna(0.0)
        else:
            # Calculate from quantity and unit_price
            out["total_amount"] = out["quantity"] * out["unit_price"]
        
        # Handle warehouse key
        if "warehouse_key" in df.columns:
            out["warehouse_key"] = pd.to_numeric(df["warehouse_key"], errors='coerce').fillna(1).astype(int)
        elif "warehouse" in df.columns:
            out["warehouse_key"] = pd.to_numeric(df["warehouse"], errors='coerce').fillna(1).astype(int)
        else:
            out["warehouse_key"] = 1
        
        # Data quality validation and filtering
        original_count = len(out)
        unmapped_customers = len(out[out['customer_key'] == 0])
        unmapped_products = len(out[out['product_key'] == 0])
        
        if unmapped_customers > 0:
            logger.warning(f"⚠️ {unmapped_customers} sales records have unmapped customers (customer_key = 0)")
        if unmapped_products > 0:
            logger.warning(f"⚠️ {unmapped_products} sales records have unmapped products (product_key = 0)")
        
        # Validate foreign keys against dimension tables
        # Get valid dimension keys
        valid_customer_keys = set(dimension_keys.get('customers', {}).values()) if dimension_keys.get('customers') else set()
        valid_product_keys = set(dimension_keys.get('products', {}).values()) if dimension_keys.get('products') else set()
        
        # If we have direct keys from API, validate them
        if "customer_key" in df.columns and "product_key" in df.columns:
            # Check for invalid customer keys
            invalid_customers = out[~out['customer_key'].isin(valid_customer_keys) & (out['customer_key'] != 0)]
            if len(invalid_customers) > 0:
                invalid_keys = invalid_customers['customer_key'].unique()
                logger.error(f"❌ Found {len(invalid_customers)} sales with invalid customer_keys: {list(invalid_keys)[:10]}")
                logger.error(f"   Valid customer keys in warehouse: {sorted(valid_customer_keys)[:20]}")
                logger.error(f"   Filtering out records with invalid customer keys...")
                out = out[out['customer_key'].isin(valid_customer_keys) | (out['customer_key'] == 0)]
            
            # Check for invalid product keys
            invalid_products = out[~out['product_key'].isin(valid_product_keys) & (out['product_key'] != 0)]
            if len(invalid_products) > 0:
                invalid_keys = invalid_products['product_key'].unique()
                logger.error(f"❌ Found {len(invalid_products)} sales with invalid product_keys: {list(invalid_keys)[:10]}")
                logger.error(f"   Valid product keys in warehouse: {sorted(valid_product_keys)[:20]}")
                logger.error(f"   Filtering out records with invalid product keys...")
                out = out[out['product_key'].isin(valid_product_keys) | (out['product_key'] == 0)]
        
        # Remove records with 0 keys (unmapped)
        out = out[(out['customer_key'] != 0) & (out['product_key'] != 0)]
        
        filtered_count = original_count - len(out)
        if filtered_count > 0:
            logger.warning(f"⚠️ Filtered out {filtered_count} sales records with invalid or missing dimension keys")
        
        logger.info(f"✅ Transformed {len(out)} valid sales records (from {original_count} total)")
        return out
        
    except Exception as e:
        logger.error(f"❌ Error transforming sales: {e}")
        logger.error(f"Available columns: {list(df.columns) if not df.empty else 'Empty DataFrame'}")
        raise


def load_to_sqlserver(df: pd.DataFrame, table_name: str, config: dict):
    """Load data to warehouse table with dw schema"""
    try:
        engine = get_engine(config)
        df.to_sql(table_name, con=engine, schema="dw", if_exists="append", index=False)
        logger.info(f"✅ Successfully loaded {len(df)} records to dw.{table_name}")
        
    except Exception as e:
        logger.error(f"❌ Failed to load data to dw.{table_name}: {str(e)}")
        raise


def run_etl(source: str = "csv", tables: list = None, validate_only: bool = False, job_id: str = None, api_endpoint: str = None):
    """
    Run ETL process with the new pipeline architecture
    
    Args:
        source: Data source type ("csv", "api_bulk", "api_individual", or direct URL)
        tables: Specific tables to process (deprecated - now processes all available)
        validate_only: If True, only validates data without loading to warehouse
        job_id: Optional job identifier for logging
        api_endpoint: For api_individual, specify the endpoint type ("customers", "products", "sales")
    """
    # Generate job ID if not provided
    if not job_id:
        import uuid
        job_id = str(uuid.uuid4())
    
    # Create job status tracker
    _create_job_status(job_id, source, validate_only)
    
    try:
        logger.info(f"🚀 Starting ETL process (Job ID: {job_id})")
        logger.info(f"📂 Source type: {source}")
        logger.info(f"🔍 Validate only: {validate_only}")
        
        # Load configuration
        config = load_config()
        
        # Create ETL pipeline
        pipeline = ETLPipeline(config)
        
        # Determine data source based on input
        data_source = None
        
        if source == "csv" or source.startswith("file://"):
            # CSV file source
            sample_dir = config.get("etl", {}).get("sample_data_dir", "sample_data")
            data_source = CSVDataSource(BASE_DIR, sample_dir)
            
        elif source == "api_bulk" or source.startswith("bulk"):
            # Bulk API source - gets all data in one call
            api_base = config.get("etl", {}).get("api_url", "http://localhost:8000")
            data_source = APIBulkDataSource(api_base)
            
        elif source == "api_individual" or source.startswith("individual"):
            # Individual API source
            if not api_endpoint:
                raise ValueError("api_endpoint must be specified for individual API calls (customers/products/sales)")
            
            if api_endpoint not in ["customers", "products", "sales"]:
                raise ValueError(f"Invalid api_endpoint: {api_endpoint}. Must be one of: customers, products, sales")
                
            api_base = config.get("etl", {}).get("api_url", "http://localhost:8000")
            endpoint_url = f"{api_base}/{api_endpoint}"
            data_source = APIIndividualDataSource(endpoint_url, api_endpoint)
            
        elif source.startswith("http"):
            # Direct URL provided - determine type from URL
            if "/all-data" in source or "bulk" in source:
                data_source = APIBulkDataSource(source)
            elif "/customers" in source:
                data_source = APIIndividualDataSource(source, "customers")
            elif "/products" in source:
                data_source = APIIndividualDataSource(source, "products")
            elif "/sales" in source:
                data_source = APIIndividualDataSource(source, "sales")
            else:
                raise ValueError(f"Cannot determine data type from URL: {source}")
                
        else:
            raise ValueError(f"Unknown source type: {source}. Supported: csv, api_bulk, api_individual, or direct URLs")
        
        # Run the pipeline
        result = pipeline.run(data_source, validate_only)
        
        # Update job status
        _update_job_status(
            job_id,
            status="completed" if result.success else "failed",
            completed_at=time.time(),
            records_processed=result.records_processed,
            records_skipped=result.records_skipped,
            duration_seconds=result.duration_seconds,
            errors=result.errors
        )
        
        # Log results
        if result.success:
            logger.info("📊 ETL Results Summary:")
            logger.info(f"   ⏱️  Duration: {result.duration_seconds:.2f} seconds")
            
            total_processed = sum(result.records_processed.values())
            total_skipped = sum(result.records_skipped.values())
            
            logger.info(f"   ✅ Records processed: {total_processed}")
            logger.info(f"   🔄 Records skipped (duplicates): {total_skipped}")
            
            for table, count in result.records_processed.items():
                if count > 0:
                    skipped = result.records_skipped.get(table, 0)
                    logger.info(f"      • {table}: {count} processed, {skipped} skipped")
                    
            if not validate_only:
                logger.info("🎉 ETL process completed successfully!")
            else:
                logger.info("🎉 ETL validation completed successfully!")
        else:
            logger.error("💥 ETL process failed!")
            if result.errors:
                for error in result.errors:
                    logger.error(f"   ❌ {error}")
        
        return result
        
    except Exception as e:
        error_msg = f"ETL orchestration failed: {str(e)}"
        logger.error(f"💥 {error_msg}")
        
        # Update job status to failed
        _update_job_status(
            job_id,
            status="failed",
            completed_at=time.time(),
            errors=[error_msg]
        )
        
        raise


# ========================================================================
# Legacy Functions (for backward compatibility)
# ========================================================================

def run_csv_etl(validate_only: bool = False, job_id: str = None):
    """Legacy wrapper for CSV ETL"""
    return run_etl("csv", validate_only=validate_only, job_id=job_id)

def run_api_etl(bulk: bool = True, endpoint: str = None, validate_only: bool = False, job_id: str = None):
    """Legacy wrapper for API ETL"""
    if bulk:
        return run_etl("api_bulk", validate_only=validate_only, job_id=job_id)
    else:
        return run_etl("api_individual", api_endpoint=endpoint, validate_only=validate_only, job_id=job_id)


# ========================================================================
# Factory Functions for Easy Usage
# ========================================================================

def create_etl_pipeline(config_path: str = None) -> ETLPipeline:
    """Factory function to create an ETL pipeline"""
    if config_path:
        global CONFIG_PATH
        CONFIG_PATH = config_path
    
    config = load_config()
    return ETLPipeline(config)

def create_csv_source(base_dir: str = None, sample_dir: str = "sample_data") -> CSVDataSource:
    """Factory function to create CSV data source"""
    base = base_dir or BASE_DIR
    return CSVDataSource(base, sample_dir)

def create_api_bulk_source(api_url: str = None) -> APIBulkDataSource:
    """Factory function to create bulk API data source"""
    if not api_url:
        config = load_config()
        api_url = config.get("etl", {}).get("api_url", "http://localhost:8000")
    return APIBulkDataSource(api_url)

def create_api_individual_source(endpoint: str, api_url: str = None) -> APIIndividualDataSource:
    """Factory function to create individual API data source"""
    if not api_url:
        config = load_config()
        base_url = config.get("etl", {}).get("api_url", "http://localhost:8000")
        api_url = f"{base_url}/{endpoint}"
    return APIIndividualDataSource(api_url, endpoint)