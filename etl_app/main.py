from fastapi import FastAPI, BackgroundTasks, HTTPException
from pydantic import BaseModel, Field
from typing import Optional, List, Dict, Any
import datetime
import logging
import uuid

from etl_app import etl

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Supply Chain Data Warehouse ETL API",

    version="1.0.0",
    
)

# Response Models
class ETLResponse(BaseModel):
    status: str = Field(..., description="ETL job status")
    message: str = Field(..., description="Status message")
    job_id: Optional[str] = Field(None, description="Unique job identifier")
    started_at: datetime.datetime = Field(default_factory=datetime.datetime.now)

class ETLStatus(BaseModel):
    status: str = Field(..., description="Current status: running, completed, failed")
    records_processed: Optional[int] = Field(None, description="Number of records processed")
    errors: List[str] = Field(default_factory=list, description="List of error messages")
    duration_seconds: Optional[float] = Field(None, description="Job duration in seconds")

class HealthResponse(BaseModel):
    status: str = Field(..., description="API health status")
    database_connected: bool = Field(..., description="Database connection status")
    timestamp: datetime.datetime = Field(default_factory=datetime.datetime.now)

# Request Models  
class ETLRequest(BaseModel):
    source: str = Field(
        default="csv", 
        description="Data source type: csv, parquet, api, oltp_sales, oltp_customers",
        example="csv"
    )
    tables: Optional[List[str]] = Field(
        default=None,
        description="Specific tables to process (optional)",
        example=["customers", "products", "sales"]
    )
    validate_only: bool = Field(
        default=False,
        description="Only validate data without loading"
    )
    oltp_query: Optional[str] = Field(
        default=None,
        description="Custom SQL query for OLTP extraction (optional)"
    )
    incremental: bool = Field(
        default=False,
        description="Incremental load (only new/changed records)"
    )

class WarehouseStatsResponse(BaseModel):
    status: str
    record_counts: Dict[str, int]
    business_metrics: Dict[str, float]
    last_updated: datetime.datetime


@app.post(
    "/run-etl",
    response_model=ETLResponse,
    summary="Run ETL Process",
    description="""
    Run ETL process from various data sources:
    
    **Supported Sources:**
    - `csv`: Load from CSV files in sample_data directory
    - `parquet`: Load from Parquet files  
    - `api`: Load from external API endpoints
    - `oltp_sales`: Extract sales data from OLTP system
    - `oltp_customers`: Extract customer data from OLTP system
    
    **Options:**
    - `validate_only`: Test extraction/transformation without loading
    - `incremental`: Load only new/changed records (for OLTP sources)
    - `oltp_query`: Custom SQL for OLTP extraction
    """,
    tags=["ETL"]
)
async def run_etl(
    request: ETLRequest, 
    background_tasks: BackgroundTasks
):
    """Run ETL process in background with support for multiple data sources"""
    import uuid
    job_id = str(uuid.uuid4())
    
    background_tasks.add_task(
        etl.run_etl, 
        source=request.source,
        tables=request.tables,
        validate_only=request.validate_only,
        job_id=job_id,
        oltp_query=request.oltp_query,
        incremental=request.incremental
    )
    
    return ETLResponse(
        status="started",
        message=f"ETL process initiated for source: {request.source} (incremental: {request.incremental})",
        job_id=job_id
    )


@app.get(
    "/health",
    response_model=HealthResponse,
    summary="API Health Check",
    tags=["Monitoring"]
)
async def health():
    """Check API and database health"""
    try:
        from etl_app.etl import load_config, build_sqlalchemy_url
        from sqlalchemy import create_engine, text
        
        config = load_config()
        url = build_sqlalchemy_url(config)
        engine = create_engine(url)
        
        # Test database connection with timeout
        with engine.connect() as conn:
            # Test basic connectivity
            conn.execute(text("SELECT 1"))
            
            # Test warehouse access
            conn.execute(text("SELECT COUNT(*) FROM dw.dim_customer"))
        
        logger.info("Health check passed - database connection successful")
        return HealthResponse(
            status="healthy",
            database_connected=True
        )
    except Exception as e:
        logger.error(f"Health check failed: {str(e)}")
        return HealthResponse(
            status="unhealthy", 
            database_connected=False
        )


@app.get(
    "/warehouse-stats",
    response_model=WarehouseStatsResponse,
    summary="Data Warehouse Statistics", 
    tags=["Monitoring"]
)
async def warehouse_stats():
    """Get warehouse statistics"""
    try:
        from etl_app.etl import load_config, build_sqlalchemy_url
        from sqlalchemy import create_engine, text
        
        config = load_config()
        engine = create_engine(build_sqlalchemy_url(config))
        
        with engine.connect() as conn:
            # Record counts
            record_counts = {}
            record_counts["dim_customer"] = conn.execute(text("SELECT COUNT(*) FROM dw.dim_customer")).scalar()
            record_counts["dim_product"] = conn.execute(text("SELECT COUNT(*) FROM dw.dim_product")).scalar()
            record_counts["dim_date"] = conn.execute(text("SELECT COUNT(*) FROM dw.dim_date")).scalar()
            record_counts["fact_sales"] = conn.execute(text("SELECT COUNT(*) FROM dw.fact_sales")).scalar()
            
            # Business metrics
            business_metrics = {}
            business_metrics["total_sales_amount"] = float(
                conn.execute(text("SELECT ISNULL(SUM(total_amount), 0) FROM dw.fact_sales")).scalar()
            )
            business_metrics["total_units_sold"] = float(
                conn.execute(text("SELECT ISNULL(SUM(quantity), 0) FROM dw.fact_sales")).scalar()
            )
            business_metrics["average_order_value"] = float(
                conn.execute(text("SELECT ISNULL(AVG(total_amount), 0) FROM dw.fact_sales")).scalar()
            )
            business_metrics["total_orders"] = float(
                conn.execute(text("SELECT COUNT(DISTINCT order_id) FROM dw.fact_sales")).scalar()
            )
            
            return WarehouseStatsResponse(
                status="success",
                record_counts=record_counts,
                business_metrics=business_metrics,
                last_updated=datetime.datetime.now()
            )
            
    except Exception as e:
        logger.error(f"Failed to get warehouse stats: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Failed to get warehouse stats: {str(e)}")


# Analytics endpoints
@app.get(
    "/analytics/customer-segments",
    summary="Customer Segmentation Analysis",
    tags=["Analytics"]
)
async def customer_segmentation():
    """Get customer segmentation analysis"""
    try:
        from analytics.supply_chain_analytics import customer_segmentation_api
        
        logger.info("Running customer segmentation analysis")
        result = customer_segmentation_api()
        
        return {
            "status": "success",
            "analysis_type": "customer_segmentation", 
            "segments": result["segments"],
            "insights": result["insights"],
            "generated_at": datetime.datetime.now()
        }
        
    except Exception as e:
        logger.error(f"Customer segmentation failed: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Customer segmentation analysis failed: {str(e)}")


@app.get(
    "/analytics/sales-anomalies",
    summary="Sales Anomaly Detection",
    tags=["Analytics"]
)
async def sales_anomaly_detection():
    """Detect sales anomalies"""
    try:
        from analytics.supply_chain_analytics import anomaly_detection_api
        
        logger.info("Running sales anomaly detection")
        result = anomaly_detection_api()
        
        return {
            "status": "success",
            "analysis_type": "anomaly_detection",
            "anomalies_detected": result["anomalies_count"],
            "anomalous_orders": result["anomalous_orders"],
            "insights": result["insights"],
            "generated_at": datetime.datetime.now()
        }
        
    except Exception as e:
        logger.error(f"Anomaly detection failed: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Anomaly detection failed: {str(e)}")


@app.get(
    "/analytics/product-performance",
    summary="Product Performance Analysis", 
    tags=["Analytics"]
)
async def product_performance():
    """Get product performance analysis"""
    try:
        from analytics.supply_chain_analytics import product_performance_api
        
        logger.info("Running product performance analysis")
        result = product_performance_api()
        
        return {
            "status": "success",
            "analysis_type": "product_performance",
            "top_products": result["top_products"],
            "performance_metrics": result["metrics"],
            "recommendations": result["recommendations"],
            "generated_at": datetime.datetime.now()
        }
        
    except Exception as e:
        logger.error(f"Product performance analysis failed: {str(e)}")
        raise HTTPException(status_code=500, detail=f"Product performance analysis failed: {str(e)}")