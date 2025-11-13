"""
Simple Data Fetch API for SupplyChainDatabase
Fetches data from customer, product, and sales tables
"""
from fastapi import HTTPException
import pyodbc
import pandas as pd
from typing import List, Dict, Any, Optional
import logging

# Database configuration
DATABASE_CONFIG = {
    'server': '(LocalDB)\\MSSQLLocalDB',
    'database': 'SupplyChainDatabase',
    'driver': 'ODBC Driver 17 for SQL Server',
    'trusted_connection': 'yes'
}

def get_database_connection():
    """Create database connection"""
    try:
        connection_string = (
            f"DRIVER={{{DATABASE_CONFIG['driver']}}};"
            f"SERVER={DATABASE_CONFIG['server']};"
            f"DATABASE={DATABASE_CONFIG['database']};"
            f"Trusted_Connection={DATABASE_CONFIG['trusted_connection']}"
        )
        return pyodbc.connect(connection_string)
    except Exception as e:
        logging.error(f"Database connection failed: {e}")
        raise HTTPException(status_code=500, detail="Database connection failed")

def fetch_customers(limit: Optional[int] = None) -> List[Dict[str, Any]]:
    """Fetch customer data"""
    try:
        conn = get_database_connection()
        
        # Build query
        query = "SELECT * FROM [dbo].[customer]"
        if limit:
            query += f" ORDER BY customer_key OFFSET 0 ROWS FETCH NEXT {limit} ROWS ONLY"
        
        # Execute query
        df = pd.read_sql(query, conn)
        conn.close()
        
        # Convert to list of dictionaries
        return df.to_dict('records')
        
    except Exception as e:
        logging.error(f"Error fetching customers: {e}")
        raise HTTPException(status_code=500, detail=f"Error fetching customers: {str(e)}")

def fetch_products(limit: Optional[int] = None) -> List[Dict[str, Any]]:
    """Fetch product data"""
    try:
        conn = get_database_connection()
        
        # Build query
        query = "SELECT * FROM [dbo].[product]"
        if limit:
            query += f" ORDER BY product_key OFFSET 0 ROWS FETCH NEXT {limit} ROWS ONLY"
        
        # Execute query
        df = pd.read_sql(query, conn)
        conn.close()
        
        # Convert to list of dictionaries
        return df.to_dict('records')
        
    except Exception as e:
        logging.error(f"Error fetching products: {e}")
        raise HTTPException(status_code=500, detail=f"Error fetching products: {str(e)}")

def fetch_sales(limit: Optional[int] = None) -> List[Dict[str, Any]]:
    """Fetch sales data with customer_id and product_id for warehouse mapping"""
    try:
        conn = get_database_connection()
        
        # Build query with JOINs to get natural keys (customer_id, product_id)
        query = """
        SELECT 
            s.sale_key,
            s.order_id,
            s.date_key,
            c.customer_id,
            p.product_id,
            s.quantity,
            s.unit_price,
            s.total_amount,
            s.warehouse_key,
            s.created_at
        FROM [dbo].[sales] s
        LEFT JOIN [dbo].[customer] c ON s.customer_key = c.customer_key
        LEFT JOIN [dbo].[product] p ON s.product_key = p.product_key
        """
        
        if limit:
            query += f" ORDER BY s.sale_key OFFSET 0 ROWS FETCH NEXT {limit} ROWS ONLY"
        
        # Execute query
        df = pd.read_sql(query, conn)
        conn.close()
        
        # Convert to list of dictionaries
        return df.to_dict('records')
        
    except Exception as e:
        logging.error(f"Error fetching sales: {e}")
        raise HTTPException(status_code=500, detail=f"Error fetching sales: {str(e)}")

def get_table_counts() -> Dict[str, int]:
    """Get record counts for all tables"""
    try:
        conn = get_database_connection()
        
        counts = {}
        
        # Get customer count
        customer_count = pd.read_sql("SELECT COUNT(*) as count FROM [dbo].[customer]", conn)
        counts['customers'] = customer_count.iloc[0]['count']
        
        # Get product count
        product_count = pd.read_sql("SELECT COUNT(*) as count FROM [dbo].[product]", conn)
        counts['products'] = product_count.iloc[0]['count']
        
        # Get sales count
        sales_count = pd.read_sql("SELECT COUNT(*) as count FROM [dbo].[sales]", conn)
        counts['sales'] = sales_count.iloc[0]['count']
        
        conn.close()
        
        return counts
        
    except Exception as e:
        logging.error(f"Error getting table counts: {e}")
        raise HTTPException(status_code=500, detail=f"Error getting table counts: {str(e)}")

def fetch_customer_by_id(customer_id: str) -> Dict[str, Any]:
    """Fetch specific customer by ID"""
    try:
        conn = get_database_connection()
        
        query = "SELECT * FROM [dbo].[customer] WHERE customer_id = ?"
        df = pd.read_sql(query, conn, params=[customer_id])
        conn.close()
        
        if df.empty:
            raise HTTPException(status_code=404, detail=f"Customer {customer_id} not found")
        
        return df.to_dict('records')[0]
        
    except HTTPException:
        raise
    except Exception as e:
        logging.error(f"Error fetching customer {customer_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Error fetching customer: {str(e)}")

def fetch_product_by_id(product_id: str) -> Dict[str, Any]:
    """Fetch specific product by ID"""
    try:
        conn = get_database_connection()
        
        query = "SELECT * FROM [dbo].[product] WHERE product_id = ?"
        df = pd.read_sql(query, conn, params=[product_id])
        conn.close()
        
        if df.empty:
            raise HTTPException(status_code=404, detail=f"Product {product_id} not found")
        
        return df.to_dict('records')[0]
        
    except HTTPException:
        raise
    except Exception as e:
        logging.error(f"Error fetching product {product_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Error fetching product: {str(e)}")

def fetch_sales_by_customer(customer_id: str, limit: Optional[int] = None) -> List[Dict[str, Any]]:
    """Fetch sales for specific customer"""
    try:
        conn = get_database_connection()
        
        query = """
        SELECT s.*, c.name as customer_name, p.name as product_name 
        FROM [dbo].[sales] s
        LEFT JOIN [dbo].[customer] c ON s.customer_id = c.customer_id
        LEFT JOIN [dbo].[product] p ON s.product_id = p.product_id
        WHERE s.customer_id = ?
        ORDER BY s.order_date DESC
        """
        
        if limit:
            query += f" OFFSET 0 ROWS FETCH NEXT {limit} ROWS ONLY"
        
        df = pd.read_sql(query, conn, params=[customer_id])
        conn.close()
        
        return df.to_dict('records')
        
    except Exception as e:
        logging.error(f"Error fetching sales for customer {customer_id}: {e}")
        raise HTTPException(status_code=500, detail=f"Error fetching sales: {str(e)}")

def check_existing_records(table_name: str, id_column: str, ids: List[str]) -> List[str]:
    """Check which IDs already exist in the warehouse database"""
    try:
        from etl_app.etl import get_engine, load_config
        
        # Get warehouse connection
        cfg = load_config()
        engine = get_engine(cfg)
        
        # Map table names to warehouse tables
        warehouse_tables = {
            "customer": "dim_customer",
            "product": "dim_product", 
            "sales": "fact_sales"
        }
        
        warehouse_table = warehouse_tables.get(table_name, table_name)
        
        # Handle empty IDs list
        if not ids:
            return []
        
        logging.info(f"🔍 Checking for existing {id_column} in dw.{warehouse_table} - {len(ids)} IDs to check")
        
        # Create placeholders for IN clause with proper quoting
        placeholders = ','.join([f"'{str(id_val)}'" for id_val in ids])
        
        try:
            query = f"SELECT {id_column} FROM dw.{warehouse_table} WHERE {id_column} IN ({placeholders})"
            logging.debug(f"Executing query: {query}")
            
            with engine.connect() as conn:
                df = pd.read_sql(query, conn)
            
            existing_ids = df[id_column].tolist() if not df.empty else []
            logging.info(f"📊 Found {len(existing_ids)} existing records in dw.{warehouse_table}")
            
            if existing_ids:
                logging.info(f"🔄 Existing IDs found: {existing_ids[:5]}{'...' if len(existing_ids) > 5 else ''}")
            
            return existing_ids
            
        except Exception as query_error:
            # If warehouse table doesn't exist yet, return empty list (no duplicates)
            logging.warning(f"⚠️ Warehouse table dw.{warehouse_table} query failed: {query_error}")
            logging.info(f"ℹ️ Assuming no existing records (table might not exist yet)")
            return []
        
    except Exception as e:
        logging.error(f"❌ Error checking existing records in warehouse {table_name}: {e}")
        return []

def get_max_order_id() -> str:
    """Get the highest order_id to prevent duplicates"""
    try:
        conn = get_database_connection()
        
        query = "SELECT MAX(order_id) as max_order_id FROM [dbo].[sales]"
        df = pd.read_sql(query, conn)
        conn.close()
        
        max_id = df.iloc[0]['max_order_id']
        return max_id if max_id else "ORD00000"
        
    except Exception as e:
        logging.error(f"Error getting max order ID: {e}")
        return "ORD00000"

def filter_new_records(data: List[Dict[str, Any]], table_name: str, id_column: str) -> List[Dict[str, Any]]:
    """Filter out records that already exist in database"""
    try:
        if not data:
            return []
        
        # Extract IDs from data
        ids = [record[id_column] for record in data if id_column in record]
        
        if not ids:
            logging.warning(f"⚠️ No {id_column} found in {table_name} data - returning all records")
            return data
        
        logging.info(f"📋 Filtering {table_name} - checking {len(ids)} records for duplicates")
        
        # Check which IDs already exist
        existing_ids = check_existing_records(table_name, id_column, ids)
        
        # Filter out existing records
        new_records = [record for record in data if record.get(id_column) not in existing_ids]
        
        duplicates_count = len(data) - len(new_records)
        if duplicates_count > 0:
            logging.warning(f"🔄 Filtered {duplicates_count} duplicate records from {table_name}")
            logging.info(f"📊 Keeping {len(new_records)} new records, skipping {duplicates_count} existing ones")
        else:
            logging.info(f"✅ All {len(new_records)} {table_name} records are new (no duplicates found)")
        
        return new_records
        
    except Exception as e:
        logging.error(f"❌ Error filtering new records for {table_name}: {e}")
        logging.warning(f"⚠️ Returning all records due to error")
        return data