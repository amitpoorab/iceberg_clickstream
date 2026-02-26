"""
Utility functions for querying and analyzing clickstream data

Use in Jupyter notebooks for interactive analysis
"""

from pyspark.sql import SparkSession
from datetime import datetime, timedelta
import pandas as pd


class ClickstreamAnalyzer:
    """Analyze clickstream data from Iceberg"""
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
        self.table = "polaris.clickstream.events"
    
    def total_events(self):
        """Get total number of events"""
        result = self.spark.sql(f"SELECT COUNT(*) as total FROM {self.table}")
        return result.collect()[0][0]
    
    def events_by_type(self):
        """Distribution of events by type"""
        query = f"""
            SELECT event_type, COUNT(*) as count, 
                   ROUND(COUNT(*) * 100 / SUM(COUNT(*)) OVER(), 2) as percentage
            FROM {self.table}
            GROUP BY event_type
            ORDER BY count DESC
        """
        return self.spark.sql(query).toPandas()
    
    def events_by_country(self, limit=10):
        """Top countries by event count"""
        query = f"""
            SELECT country, COUNT(*) as count
            FROM {self.table}
            GROUP BY country
            ORDER BY count DESC
            LIMIT {limit}
        """
        return self.spark.sql(query).toPandas()
    
    def events_by_device(self):
        """Distribution by device type"""
        query = f"""
            SELECT device_type, COUNT(*) as count,
                   ROUND(COUNT(*) * 100 / SUM(COUNT(*)) OVER(), 2) as percentage
            FROM {self.table}
            GROUP BY device_type
            ORDER BY count DESC
        """
        return self.spark.sql(query).toPandas()
    
    def bounce_rate(self):
        """Overall bounce rate"""
        query = f"""
            SELECT 
                COUNT(CASE WHEN is_bounce THEN 1 END) as bounces,
                COUNT(*) as total,
                ROUND(COUNT(CASE WHEN is_bounce THEN 1 END) * 100.0 / COUNT(*), 2) as bounce_rate_percent
            FROM {self.table}
        """
        return self.spark.sql(query).collect()[0]
    
    def avg_page_load_time(self):
        """Average page load time"""
        query = f"""
            SELECT 
                ROUND(AVG(page_load_time_ms), 2) as avg_load_time_ms,
                MIN(page_load_time_ms) as min_load_time_ms,
                MAX(page_load_time_ms) as max_load_time_ms
            FROM {self.table}
        """
        return self.spark.sql(query).collect()[0]
    
    def avg_time_on_page(self):
        """Average time spent on page"""
        query = f"""
            SELECT 
                ROUND(AVG(time_on_page_seconds), 2) as avg_time_seconds,
                MIN(time_on_page_seconds) as min_time_seconds,
                MAX(time_on_page_seconds) as max_time_seconds
            FROM {self.table}
        """
        return self.spark.sql(query).collect()[0]
    
    def top_pages(self, limit=10):
        """Most visited pages"""
        query = f"""
            SELECT page_url, COUNT(*) as views
            FROM {self.table}
            GROUP BY page_url
            ORDER BY views DESC
            LIMIT {limit}
        """
        return self.spark.sql(query).toPandas()
    
    def user_behavior_summary(self):
        """Summary of user behavior metrics"""
        query = f"""
            SELECT 
                COUNT(DISTINCT user_id) as unique_users,
                COUNT(DISTINCT session_id) as unique_sessions,
                ROUND(COUNT(*) / COUNT(DISTINCT session_id), 2) as avg_events_per_session,
                ROUND(AVG(scroll_depth_percent), 2) as avg_scroll_depth
            FROM {self.table}
        """
        return self.spark.sql(query).collect()[0]
    
    def browser_distribution(self):
        """Distribution by browser"""
        query = f"""
            SELECT browser, COUNT(*) as count,
                   ROUND(COUNT(*) * 100 / SUM(COUNT(*)) OVER(), 2) as percentage
            FROM {self.table}
            GROUP BY browser
            ORDER BY count DESC
        """
        return self.spark.sql(query).toPandas()
    
    def generate_report(self):
        """Generate a comprehensive analysis report"""
        print("\n" + "="*80)
        print("CLICKSTREAM DATA ANALYSIS REPORT")
        print("="*80 + "\n")
        
        # Summary stats
        total = self.total_events()
        user_stats = self.user_behavior_summary()
        
        print(f"Total Events: {total:,}")
        print(f"Unique Users: {user_stats[0]:,}")
        print(f"Unique Sessions: {user_stats[1]:,}")
        print(f"Avg Events/Session: {user_stats[2]}")
        print(f"Avg Scroll Depth: {user_stats[3]}%\n")
        
        # Performance
        load_time = self.avg_page_load_time()
        page_time = self.avg_time_on_page()
        
        print(f"Avg Page Load Time: {load_time[0]}ms")
        print(f"Avg Time on Page: {page_time[0]}s\n")
        
        # Bounce rate
        bounce = self.bounce_rate()
        print(f"Bounce Rate: {bounce[2]}%\n")
        
        # Top pages
        print("Top 5 Pages:")
        print(self.top_pages(5).to_string(index=False))
        print()
        
        # Device distribution
        print("Device Distribution:")
        print(self.events_by_device().to_string(index=False))
        print()
        
        # Event types
        print("Event Type Distribution:")
        print(self.events_by_type().to_string(index=False))
        print()
        
        # Top countries
        print("Top 10 Countries:")
        print(self.events_by_country(10).to_string(index=False))
        
        print("\n" + "="*80 + "\n")


# Example usage (run in Jupyter)
if __name__ == "__main__":
    """
    In Jupyter notebook, run:
    
    from pyspark.sql import SparkSession
    from analyze_clickstream import ClickstreamAnalyzer
    
    spark = SparkSession.builder.appName("analysis").getOrCreate()
    analyzer = ClickstreamAnalyzer(spark)
    analyzer.generate_report()
    """
    pass
