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
        description="Data source type: csv, parquet, api",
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

class WarehouseStatsResponse(BaseModel):
    status: str
    record_counts: Dict[str, int]
    business_metrics: Dict[str, float]
    last_updated: datetime.datetime

class ETLJobStatusResponse(BaseModel):
    job_id: str
    status: str = Field(..., description="Job status: running, completed, failed")
    source: str = Field(..., description="Data source type")
    started_at: datetime.datetime
    completed_at: Optional[datetime.datetime] = None
    records_processed: Optional[Dict[str, int]] = None
    records_skipped: Optional[Dict[str, int]] = None
    duration_seconds: Optional[float] = None
    errors: Optional[List[str]] = None
    validate_only: bool = False



@app.post(
    "/run-etl",
    response_model=ETLResponse,
    summary="Run ETL Process",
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
        job_id=job_id
    )
    
    return ETLResponse(
        status="started",
        message=f"ETL process initiated for source: {request.source}",
        job_id=job_id
    )


@app.get(
    "/etl-status/{job_id}",
    response_model=ETLJobStatusResponse,
    summary="Get ETL Job Status",
    tags=["ETL"]
)
async def get_etl_status(job_id: str):
    """Get status of a specific ETL job by job ID"""
    try:
        from etl_app.etl import get_job_status
        
        job_status = get_job_status(job_id)
        
        if not job_status:
            raise HTTPException(status_code=404, detail=f"Job {job_id} not found")
        
        return ETLJobStatusResponse(
            job_id=job_status.job_id,
            status=job_status.status,
            source=job_status.source,
            started_at=datetime.datetime.fromtimestamp(job_status.started_at),
            completed_at=datetime.datetime.fromtimestamp(job_status.completed_at) if job_status.completed_at else None,
            records_processed=job_status.records_processed,
            records_skipped=job_status.records_skipped,
            duration_seconds=job_status.duration_seconds,
            errors=job_status.errors,
            validate_only=job_status.validate_only
        )
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error retrieving job status: {e}")
        raise HTTPException(status_code=500, detail=f"Error retrieving job status: {str(e)}")

@app.get(
    "/etl-jobs",
    summary="Get All ETL Jobs",
    tags=["ETL"]
)
async def get_all_etl_jobs(limit: Optional[int] = 10):
    """Get list of all ETL jobs (most recent first)"""
    try:
        from etl_app.etl import get_all_job_statuses
        
        all_jobs = get_all_job_statuses()
        
        # Sort by started_at descending (most recent first)
        sorted_jobs = sorted(
            all_jobs.values(),
            key=lambda x: x.started_at,
            reverse=True
        )
        
        # Apply limit
        if limit:
            sorted_jobs = sorted_jobs[:limit]
        
        # Convert to response format
        jobs_list = []
        for job_status in sorted_jobs:
            jobs_list.append({
                "job_id": job_status.job_id,
                "status": job_status.status,
                "source": job_status.source,
                "started_at": datetime.datetime.fromtimestamp(job_status.started_at),
                "completed_at": datetime.datetime.fromtimestamp(job_status.completed_at) if job_status.completed_at else None,
                "duration_seconds": job_status.duration_seconds,
                "validate_only": job_status.validate_only,
                "total_processed": sum(job_status.records_processed.values()) if job_status.records_processed else 0,
                "total_skipped": sum(job_status.records_skipped.values()) if job_status.records_skipped else 0
            })
        
        return {
            "status": "success",
            "count": len(jobs_list),
            "jobs": jobs_list
        }
        
    except Exception as e:
        logger.error(f"Error retrieving all jobs: {e}")
        raise HTTPException(status_code=500, detail=f"Error retrieving all jobs: {str(e)}")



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

# ==========================================
# DATA FETCH API ENDPOINTS
# ==========================================

@app.get("/api/customers", summary="Get all customers", tags=["Data Fetch"])
async def get_customers(limit: Optional[int] = None):
    """Fetch customer data from SupplyChainDatabase"""
    try:
        from etl_app.data_api import fetch_customers
        customers = fetch_customers(limit)
        return {
            "status": "success",
            "count": len(customers),
            "customers": customers
        }
    except Exception as e:
        logger.error(f"Error fetching customers: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/products", summary="Get all products", tags=["Data Fetch"])
async def get_products(limit: Optional[int] = None):
    """Fetch product data from SupplyChainDatabase"""
    try:
        from etl_app.data_api import fetch_products
        products = fetch_products(limit)
        return {
            "status": "success",
            "count": len(products),
            "products": products
        }
    except Exception as e:
        logger.error(f"Error fetching products: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/sales", summary="Get all sales", tags=["Data Fetch"])
async def get_sales(limit: Optional[int] = None):
    """Fetch sales data from SupplyChainDatabase"""
    try:
        from etl_app.data_api import fetch_sales
        sales = fetch_sales(limit)
        return {
            "status": "success",
            "count": len(sales),
            "sales": sales
        }
    except Exception as e:
        logger.error(f"Error fetching sales: {e}")
        raise HTTPException(status_code=500, detail=str(e))



@app.get("/api/all-data", summary="Get all data (customers, products, sales)", tags=["Data Fetch"])
async def get_all_data(customer_limit: Optional[int] = None, product_limit: Optional[int] = None, sales_limit: Optional[int] = None):
    """Get combined data for ETL processing - customers, products, and sales in one API call"""
    try:
        from etl_app.data_api import fetch_customers, fetch_products, fetch_sales
        
        # Fetch all data
        customers = fetch_customers(customer_limit)
        products = fetch_products(product_limit) 
        sales = fetch_sales(sales_limit)
        
        return {
            "status": "success",
            "timestamp": datetime.datetime.now(),
            "data": {
                "customers": customers,
                "products": products, 
                "sales": sales
            },
            "counts": {
                "customers": len(customers),
                "products": len(products),
                "sales": len(sales)
            }
        }
        
    except Exception as e:
        logger.error(f"Error fetching combined data: {e}")
        raise HTTPException(status_code=500, detail=str(e))