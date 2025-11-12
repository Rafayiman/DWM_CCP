# Data Warehouse Implementation for Supply Chain and Logistics Data Hub

A comprehensive Data Warehouse solution for Supply Chain and Logistics data with ETL pipelines, real-time analytics, and Power BI integration.

## 🎯 Features

### Data Architecture
- **Star Schema Design**: Optimized SQL Server data warehouse with dimension and fact tables
- **Multiple Data Sources**: Support for CSV files, API endpoints (bulk & individual), and direct database connections
- **Automated ETL Pipeline**: FastAPI-based ETL with job tracking and monitoring
- **Real-time Analytics**: Built-in supply chain analytics and anomaly detection

### ETL Capabilities
- ✅ Multiple data source support (CSV, API Bulk, API Individual)
- ✅ Automatic duplicate detection and filtering
- ✅ Background job processing with status tracking
- ✅ Job history and metrics (last 50 jobs retained)
- ✅ Validation mode (dry-run without loading)
- ✅ Configurable via `config.yaml`

### Analytics & Reporting
- 📊 Customer segmentation analysis
- 📈 Sales anomaly detection
- 🏆 Product performance tracking
- 📉 Warehouse statistics and business metrics
- 💼 Power BI dashboard integration

## 📂 Project Structure

```
DWM_CCP/
├── config.yaml                 # Configuration (DB connection, ETL settings)
├── requirements.txt            # Python dependencies
├── README.md                   # This file
├── ETL_STATUS_API.md          # Detailed API documentation
│
├── sql/
│   └── schema_star_schema.sql # Data warehouse DDL (star schema)
│
├── etl_app/
│   ├── __init__.py
│   ├── main.py                # FastAPI application & endpoints
│   ├── etl.py                 # ETL pipeline logic
│   └── data_api.py            # Data fetch API from source database
│
├── analytics/
│   └── supply_chain_analytics.py  # Analytics & ML functions
│
├── sample_data/
│   ├── customers.csv          # Sample customer data
│   ├── products.csv           # Sample product data
│   └── sales.csv              # Sample sales data
│
└── PowerBi/
    └── PowerBi_Dashboard.pbip # Power BI dashboard project
```

## 🚀 Quickstart

### 1. Setup Environment

Create a Python virtual environment and install dependencies:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 2. Configure Database Connection

Edit `config.yaml` with your SQL Server details:

```yaml
sql_server:
  driver: "ODBC Driver 17 for SQL Server"
  server: "(LocalDB)\\MSSQLLocalDB"
  database: "DatawareHouseHubSupplyChain"
  username: ""      
  password: ""  
  trusted_connection: true

etl:
  sample_data_dir: "sample_data"
  api_url: "http://localhost:8000"
```

### 3. Initialize Database Schema

Run the SQL Server schema creation script:

```powershell
# Using sqlcmd or SQL Server Management Studio
sqlcmd -S "(LocalDB)\MSSQLLocalDB" -i sql\schema_star_schema.sql
```

### 4. Start the FastAPI Application

```powershell
uvicorn etl_app.main:app --reload
```

The API will be available at: `http://localhost:8000`

Interactive API documentation: `http://localhost:8000/docs`

## 📡 API Endpoints

### ETL Operations

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/run-etl` | POST | Start ETL process (returns job_id) |
| `/etl-status/latest` | GET | Get latest ETL job status |
| `/etl-status/{job_id}` | GET | Get specific job status |
| `/etl-jobs` | GET | List all ETL jobs |

### Data Fetch (Source Database)

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/customers` | GET | Fetch customer data |
| `/api/products` | GET | Fetch product data |
| `/api/sales` | GET | Fetch sales data |
| `/api/all-data` | GET | Fetch all data in one call |

### Monitoring & Health

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/health` | GET | API and database health check |
| `/warehouse-stats` | GET | Warehouse statistics and metrics |

### Analytics

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/analytics/customer-segments` | GET | Customer segmentation analysis |
| `/analytics/sales-anomalies` | GET | Sales anomaly detection |
| `/analytics/product-performance` | GET | Product performance analysis |

## 💻 Usage Examples

### Run ETL from CSV Files

```powershell
# Using PowerShell
$response = Invoke-RestMethod -Uri "http://localhost:8000/run-etl" -Method POST -ContentType "application/json" -Body '{"source":"csv"}'
$jobId = $response.job_id

# Check status
Invoke-RestMethod -Uri "http://localhost:8000/etl-status/$jobId"
```

### Run ETL from API (Bulk)

```bash
curl -X POST "http://localhost:8000/run-etl" \
  -H "Content-Type: application/json" \
  -d '{"source":"api_bulk"}'
```

### Track ETL Job Status

```bash
# Get latest job
curl "http://localhost:8000/etl-status/latest"

# Get all recent jobs
curl "http://localhost:8000/etl-jobs?limit=10"
```

### Python Example

```python
import requests
import time

# Start ETL
response = requests.post('http://localhost:8000/run-etl', json={
    'source': 'api_bulk',
    'validate_only': False
})
job_id = response.json()['job_id']
print(f"Job started: {job_id}")

# Poll until complete
while True:
    status = requests.get(f'http://localhost:8000/etl-status/{job_id}').json()
    print(f"Status: {status['status']}")
    
    if status['status'] in ['completed', 'failed']:
        break
    time.sleep(2)

# Print results
if status['status'] == 'completed':
    print(f"Records processed: {status['records_processed']}")
    print(f"Duration: {status['duration_seconds']}s")
```

## 🏗️ Data Warehouse Schema

### Dimension Tables
- `dw.dim_customer` - Customer dimension
- `dw.dim_product` - Product dimension  
- `dw.dim_location` - Location dimension
- `dw.dim_date` - Date dimension (auto-generated)

### Fact Tables
- `dw.fact_sales` - Sales transactions

All tables include surrogate keys and maintain referential integrity.

## 📊 Power BI Integration

Power BI dashboard is available in `PowerBi/PowerBi_Dashboard.pbip`:

**Key Visualizations:**
- Revenue by category, country, and industry
- Sales trends over time
- Top products performance
- KPIs: Total sales, customers, products

**Connection String:**
```
Server: (LocalDB)\MSSQLLocalDB
Database: DatawareHouseHubSupplyChain
```

## 🔧 Configuration

### Database Configuration (`config.yaml`)

The system reads all database settings from `config.yaml`:

```yaml
sql_server:
  driver: "ODBC Driver 17 for SQL Server"
  server: "(LocalDB)\\MSSQLLocalDB"
  database: "DatawareHouseHubSupplyChain"
  trusted_connection: true
```

### ETL Configuration

```yaml
etl:
  sample_data_dir: "sample_data"
  api_url: "http://localhost:8000"
```

## 📈 Analytics Features

### Customer Segmentation
Uses clustering to identify customer segments based on purchasing behavior.

### Anomaly Detection
Detects unusual sales patterns using statistical methods.

### Product Performance
Analyzes product sales, revenue, and trends.

## 🛠️ Development

### Running Tests

```powershell
pytest tests/
```

### Code Style

```powershell
# Format code
black etl_app/

# Lint
flake8 etl_app/
```

## 📝 Additional Documentation

- **ETL Status API**: See `ETL_STATUS_API.md` for detailed API documentation
- **SQL Schema**: See `sql/schema_star_schema.sql` for database structure
- **Analytics**: See `analytics/supply_chain_analytics.py` for analysis functions

## 🔍 Troubleshooting

### Database Connection Issues

1. Verify SQL Server is running:
   ```powershell
   sqllocaldb info MSSQLLocalDB
   ```

2. Check ODBC driver installation:
   ```powershell
   Get-OdbcDriver
   ```

3. Test connection string in `config.yaml`

### ETL Issues

1. Check logs in the console output
2. Use validation mode: `{"source":"csv", "validate_only": true}`
3. Check job status: `GET /etl-status/latest`

## 📋 Requirements

- **Python**: 3.8+
- **SQL Server**: 2019+ or LocalDB
- **ODBC Driver**: 17 for SQL Server
- **Power BI**: Desktop (for dashboard)

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Submit a pull request

## 📄 License

This project is for educational purposes.

## 🎓 Project Context

This is a Data Warehouse Management course project focusing on:
- Dimensional modeling (star schema)
- ETL pipeline development
- Real-time analytics
- Business intelligence integration
- Supply chain data analysis

---

**Note**: For detailed API documentation and advanced usage, see `ETL_STATUS_API.md`.