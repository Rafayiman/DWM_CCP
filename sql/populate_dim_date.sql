-- Populate dim_date dimension table for Power BI star schema
-- This creates unique date records for the date range in your sales data
-- Each date_key will be unique, allowing proper many-to-one relationships

USE [SupplyChainDatabase];
GO

-- ============================================
-- Create and populate dw.dim_date table
-- ============================================

-- Generate dates for the entire year 2025 (and beyond if needed)
-- Using a Common Table Expression (CTE) to generate date sequence

DECLARE @StartDate DATE = '2025-01-01';
DECLARE @EndDate DATE = '2025-12-31';

WITH DateSequence AS (
    SELECT @StartDate AS DateValue
    UNION ALL
    SELECT DATEADD(DAY, 1, DateValue)
    FROM DateSequence
    WHERE DateValue < @EndDate
)
INSERT INTO dw.dim_date (
    date_key,
    full_date,
    year,
    quarter,
    month,
    day,
    day_of_week,
    is_weekend
)
SELECT 
    FORMAT(DateValue, 'yyyyMMdd') AS date_key,
    DateValue AS full_date,
    YEAR(DateValue) AS year,
    DATEPART(QUARTER, DateValue) AS quarter,
    MONTH(DateValue) AS month,
    DAY(DateValue) AS day,
    DATEPART(WEEKDAY, DateValue) AS day_of_week,
    CASE 
        WHEN DATEPART(WEEKDAY, DateValue) IN (1, 7) THEN 1  -- Sunday=1, Saturday=7
        ELSE 0 
    END AS is_weekend
FROM DateSequence
OPTION (MAXRECURSION 366);  -- Allow recursion for full year
GO

-- Verify the dim_date table
SELECT 
    'Total Dates' as Info,
    COUNT(*) as [Count],
    MIN(full_date) as StartDate,
    MAX(full_date) as EndDate
FROM dw.dim_date;
GO

-- Show sample records
SELECT TOP 10 
    date_key,
    full_date,
    year,
    quarter,
    month,
    day,
    day_of_week,
    is_weekend
FROM dw.dim_date
ORDER BY date_key;
GO

-- Check that all sales date_keys exist in dim_date
SELECT 'Sales dates missing from dim_date' as [Check], COUNT(*) as [Count]
FROM dbo.sales s
WHERE NOT EXISTS (
    SELECT 1 FROM dw.dim_date d 
    WHERE d.date_key = s.date_key
);
GO

-- If you find missing dates, this query will show them
SELECT DISTINCT s.date_key as 'Missing Date Keys'
FROM dbo.sales s
WHERE NOT EXISTS (
    SELECT 1 FROM dw.dim_date d 
    WHERE d.date_key = s.date_key
)
ORDER BY s.date_key;
GO

PRINT '==============================================';
PRINT 'dim_date dimension table populated!';
PRINT '==============================================';
PRINT '';
PRINT 'Key Points for Power BI:';
PRINT '- dim_date.date_key is the PRIMARY KEY (unique)';
PRINT '- Multiple sales can occur on the same date';
PRINT '- Relationship: fact_sales.date_key (many) -> dim_date.date_key (one)';
PRINT '';
PRINT 'Next steps in Power BI:';
PRINT '1. Import dw.dim_date table';
PRINT '2. Create relationship: fact_sales[date_key] -> dim_date[date_key]';
PRINT '3. Mark dim_date as Date Table (Table Tools > Mark as Date Table)';
PRINT '4. Set full_date as the date column';
GO
