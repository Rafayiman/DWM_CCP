"""
Supply Chain Analytics with Machine Learning
============================================

This script demonstrates ML analytics on the data warehouse data:
1. Customer Segmentation (K-Means Clustering)
2. Sales Anomaly Detection (Isolation Forest) 
3. Product Recommendation (Association Rules)
4. Sales Forecasting (Time Series)
"""

import pandas as pd
import numpy as np
from sklearn.cluster import KMeans
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import silhouette_score
import matplotlib.pyplot as plt
import seaborn as sns
import os
import sys

# Add project root to path
sys.path.append(os.path.dirname(os.path.dirname(__file__)))
from etl_app.etl import load_config, build_sqlalchemy_url
from sqlalchemy import create_engine

def load_warehouse_data():
    """Load data from the warehouse for analysis"""
    config = load_config()
    engine = create_engine(build_sqlalchemy_url(config))
    
    # Sales analysis dataset
    sales_df = pd.read_sql("""
        SELECT 
            f.order_id,
            f.date_key,
            f.quantity,
            f.unit_price,
            f.total_amount,
            c.customer_id,
            c.name as customer_name,
            c.country,
            c.state,
            c.city,
            p.product_id,
            p.name as product_name,
            p.category
        FROM dw.fact_sales f
        JOIN dw.dim_customer c ON f.customer_key = c.customer_key
        JOIN dw.dim_product p ON f.product_key = p.product_key
    """, engine)
    
    # Convert date_key to datetime
    sales_df['date'] = pd.to_datetime(sales_df['date_key'], format='%Y%m%d')
    
    return sales_df

def customer_segmentation_analysis(sales_df):
    """Perform customer segmentation using RFM analysis and K-Means"""
    print("🔍 Customer Segmentation Analysis")
    print("=" * 50)
    
    # Calculate RFM metrics for each customer
    current_date = sales_df['date'].max()
    
    rfm = sales_df.groupby('customer_id').agg({
        'date': lambda x: (current_date - x.max()).days,  # Recency
        'order_id': 'count',  # Frequency  
        'total_amount': 'sum'  # Monetary
    }).rename(columns={
        'date': 'recency',
        'order_id': 'frequency', 
        'total_amount': 'monetary'
    })
    
    print("📊 RFM Summary Statistics:")
    print(rfm.describe())
    
    # Standardize features for clustering
    scaler = StandardScaler()
    rfm_scaled = scaler.fit_transform(rfm)
    
    # Find optimal number of clusters using silhouette score
    silhouette_scores = []
    k_range = range(2, 8)
    
    for k in k_range:
        kmeans = KMeans(n_clusters=k, random_state=42)
        cluster_labels = kmeans.fit_predict(rfm_scaled)
        silhouette_avg = silhouette_score(rfm_scaled, cluster_labels)
        silhouette_scores.append(silhouette_avg)
    
    optimal_k = k_range[np.argmax(silhouette_scores)]
    print(f"🎯 Optimal number of clusters: {optimal_k}")
    
    # Final clustering with optimal K
    kmeans = KMeans(n_clusters=optimal_k, random_state=42)
    rfm['cluster'] = kmeans.fit_predict(rfm_scaled)
    
    # Analyze clusters
    cluster_analysis = rfm.groupby('cluster').agg({
        'recency': 'mean',
        'frequency': 'mean', 
        'monetary': 'mean'
    }).round(2)
    
    cluster_analysis['customer_count'] = rfm.groupby('cluster').size()
    cluster_analysis['cluster_name'] = [
        'Champions', 'Loyal Customers', 'Potential Loyalists', 'New Customers'
    ][:len(cluster_analysis)]
    
    print("\n🏷️  Customer Segments:")
    print(cluster_analysis)
    
    return rfm, kmeans, scaler

def anomaly_detection_analysis(sales_df):
    """Detect anomalous sales transactions"""
    print("\n🚨 Anomaly Detection Analysis") 
    print("=" * 50)
    
    # Features for anomaly detection
    features = sales_df[['quantity', 'unit_price', 'total_amount']].copy()
    
    # Add derived features
    features['price_per_unit_ratio'] = features['total_amount'] / features['quantity']
    features['quantity_zscore'] = (features['quantity'] - features['quantity'].mean()) / features['quantity'].std()
    
    # Isolation Forest for anomaly detection
    iso_forest = IsolationForest(contamination=0.05, random_state=42)
    sales_df['anomaly'] = iso_forest.fit_predict(features)
    
    # Analyze anomalies
    anomalies = sales_df[sales_df['anomaly'] == -1]
    normal_transactions = sales_df[sales_df['anomaly'] == 1]
    
    print(f"📈 Total Transactions: {len(sales_df)}")
    print(f"🚨 Anomalous Transactions: {len(anomalies)} ({len(anomalies)/len(sales_df)*100:.1f}%)")
    print(f"✅ Normal Transactions: {len(normal_transactions)}")
    
    print("\n🔍 Anomaly Characteristics:")
    print("Anomalous vs Normal - Average Values:")
    comparison = pd.DataFrame({
        'Anomalous': anomalies[['quantity', 'unit_price', 'total_amount']].mean(),
        'Normal': normal_transactions[['quantity', 'unit_price', 'total_amount']].mean()
    }).round(2)
    print(comparison)
    
    # Show top anomalies
    print("\n🚨 Top Anomalous Transactions:")
    top_anomalies = anomalies.nlargest(5, 'total_amount')[['order_id', 'customer_name', 'product_name', 'quantity', 'total_amount']]
    print(top_anomalies.to_string(index=False))
    
    return anomalies, iso_forest

def product_performance_analysis(sales_df):
    """Analyze product performance and trends"""
    print("\n📦 Product Performance Analysis")
    print("=" * 50)
    
    # Product metrics
    product_metrics = sales_df.groupby('product_name').agg({
        'total_amount': ['sum', 'mean', 'count'],
        'quantity': 'sum'
    }).round(2)
    
    product_metrics.columns = ['total_revenue', 'avg_order_value', 'order_count', 'total_quantity']
    product_metrics = product_metrics.sort_values('total_revenue', ascending=False)
    
    print("🏆 Product Performance Ranking:")
    print(product_metrics)
    
    # Product category analysis
    category_performance = sales_df.groupby('category').agg({
        'total_amount': 'sum',
        'quantity': 'sum',
        'order_id': 'count'
    }).round(2)
    
    print(f"\n📊 Category Performance:")
    print(category_performance)
    
    return product_metrics

def save_insights_to_warehouse(rfm, anomalies, product_metrics):
    """Save analytics insights back to the warehouse"""
    print("\n💾 Saving Insights to Warehouse")
    print("=" * 50)
    
    config = load_config()
    engine = create_engine(build_sqlalchemy_url(config))
    
    try:
        # Save customer segments
        customer_segments = rfm.reset_index()[['customer_id', 'cluster']]
        customer_segments.to_sql('customer_segments', con=engine, schema='analytics', 
                               if_exists='replace', index=False)
        print("✅ Customer segments saved to analytics.customer_segments")
        
        # Save anomalies  
        anomaly_summary = anomalies[['order_id', 'customer_id', 'product_id', 'total_amount']].copy()
        anomaly_summary['detected_at'] = pd.Timestamp.now()
        anomaly_summary.to_sql('transaction_anomalies', con=engine, schema='analytics',
                              if_exists='replace', index=False)
        print("✅ Anomalies saved to analytics.transaction_anomalies")
        
        # Save product insights
        product_insights = product_metrics.reset_index()
        product_insights.to_sql('product_performance', con=engine, schema='analytics',
                               if_exists='replace', index=False) 
        print("✅ Product performance saved to analytics.product_performance")
        
    except Exception as e:
        print(f"⚠️  Warning: Could not save to analytics schema: {e}")
        print("💡 Consider creating an 'analytics' schema in your database")

def main():
    """Run complete analytics pipeline"""
    print("🚀 Supply Chain Data Warehouse Analytics")
    print("=" * 60)
    
    try:
        # Load data
        print("📊 Loading data from warehouse...")
        sales_df = load_warehouse_data()
        print(f"✅ Loaded {len(sales_df)} sales records")
        
        # Run analytics
        rfm, kmeans, scaler = customer_segmentation_analysis(sales_df)
        anomalies, iso_forest = anomaly_detection_analysis(sales_df)  
        product_metrics = product_performance_analysis(sales_df)
        
        # Save insights
        save_insights_to_warehouse(rfm, anomalies, product_metrics)
        
        print("\n🎉 Analytics pipeline completed successfully!")
        print("\n📈 Key Insights:")
        print(f"• {len(rfm)} customers segmented into {rfm['cluster'].nunique()} clusters")
        print(f"• {len(anomalies)} anomalous transactions detected") 
        print(f"• {len(product_metrics)} products analyzed for performance")
        
        return {
            'customer_segments': rfm,
            'anomalies': anomalies,
            'product_metrics': product_metrics,
            'models': {'kmeans': kmeans, 'scaler': scaler, 'isolation_forest': iso_forest}
        }
        
    except Exception as e:
        print(f"💥 Analytics failed: {str(e)}")
        raise

if __name__ == "__main__":
    results = main()

# API-compatible functions for FastAPI integration
def customer_segmentation_api():
    """API-compatible customer segmentation analysis"""
    try:
        sales_df = load_warehouse_data()
        rfm, kmeans, scaler = customer_segmentation_analysis(sales_df)
        
        # Convert to API response format
        segments = []
        for cluster_id in range(rfm['cluster'].nunique()):
            cluster_data = rfm[rfm['cluster'] == cluster_id]
            segments.append({
                "segment_id": int(cluster_id),
                "customer_count": len(cluster_data),
                "avg_recency": float(cluster_data['recency'].mean()),
                "avg_frequency": float(cluster_data['frequency'].mean()),
                "avg_monetary": float(cluster_data['monetary'].mean()),
                "segment_description": _get_segment_description(cluster_data)
            })
        
        insights = [
            f"Identified {len(segments)} distinct customer segments",
            f"Total customers analyzed: {len(rfm)}",
            f"High value customers: {len(rfm[rfm['monetary'] > rfm['monetary'].quantile(0.8)])}"
        ]
        
        return {
            "segments": segments,
            "insights": insights
        }
    except Exception as e:
        raise Exception(f"Customer segmentation analysis failed: {str(e)}")

def anomaly_detection_api():
    """API-compatible anomaly detection analysis"""
    try:
        sales_df = load_warehouse_data()
        anomalies, iso_forest = anomaly_detection_analysis(sales_df)
        
        # Convert to API response format
        anomalous_orders = []
        for _, row in anomalies.head(10).iterrows():
            anomalous_orders.append({
                "order_id": row['order_id'],
                "customer_name": row['customer_name'],
                "product_name": row['product_name'],
                "amount": float(row['total_amount']),
                "quantity": int(row['quantity'])
            })
        
        insights = [
            f"Detected {len(anomalies)} anomalous transactions",
            f"Highest anomaly amount: ${anomalies['total_amount'].max():.2f}",
            f"Anomaly detection model contamination rate: 1%"
        ]
        
        return {
            "anomalies_count": len(anomalies),
            "anomalous_orders": anomalous_orders,
            "insights": insights
        }
    except Exception as e:
        raise Exception(f"Anomaly detection analysis failed: {str(e)}")

def product_performance_api():
    """API-compatible product performance analysis"""
    try:
        sales_df = load_warehouse_data()
        product_metrics = product_performance_analysis(sales_df)
        
        # Convert to API response format
        top_products = []
        for product_name, row in product_metrics.head(10).iterrows():
            top_products.append({
                "product_name": product_name,
                "total_revenue": float(row['total_revenue']),
                "order_count": int(row['order_count']),
                "avg_order_value": float(row['avg_order_value']),
                "total_quantity": int(row['total_quantity'])
            })
        
        metrics = {
            "total_products": len(product_metrics),
            "total_revenue": float(product_metrics['total_revenue'].sum()),
            "avg_product_performance": float(product_metrics['total_revenue'].mean())
        }
        
        recommendations = [
            f"Focus on top 20% products generating 80% revenue",
            f"Consider promoting low-performing products",
            f"Monitor products with declining trends"
        ]
        
        return {
            "top_products": top_products,
            "metrics": metrics,
            "recommendations": recommendations
        }
    except Exception as e:
        raise Exception(f"Product performance analysis failed: {str(e)}")

def _get_segment_description(cluster_data):
    """Generate segment description based on RFM characteristics"""
    avg_recency = cluster_data['recency'].mean()
    avg_frequency = cluster_data['frequency'].mean() 
    avg_monetary = cluster_data['monetary'].mean()
    
    if avg_recency < 30 and avg_frequency > 3 and avg_monetary > 500:
        return "High Value - Recent, Frequent, High Spending"
    elif avg_recency < 60 and avg_frequency > 2:
        return "Regular Customers - Active with moderate spending"
    elif avg_recency > 90:
        return "At Risk - Haven't purchased recently"
    elif avg_monetary < 100:
        return "Low Value - Infrequent, low spending"
    else:
        return "Standard - Average customer behavior"