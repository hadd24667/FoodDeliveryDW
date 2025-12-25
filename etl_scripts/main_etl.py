"""
Main ETL Pipeline cho Data Warehouse hình sao
Thứ tự thực thi:
1. Customer (dim_customer) - dimension trung tâm
2. Orders (fact_orders) - tạo dim_restaurant, dim_date
3. Reviews (fact_reviews)
4. Events (fact_app_events) - tạo dim_product
"""

from customer_etl import main as customer_main
from etl_transaction import main as orders_main
from etl_reviews import main as reviews_main
from etl_event_script import main as events_main
from sqlalchemy import text
from db_connection import get_engine
import sys

engine = get_engine()

def verify_schema():
    """Kiểm tra và tạo schema nếu chưa tồn tại"""
    try:
        with engine.begin() as conn:
            conn.execute(text("CREATE SCHEMA IF NOT EXISTS dw"))
        print("✅ Schema 'dw' verified")
        return True
    except Exception as e:
        print(f"❌ Schema verification failed: {e}")
        return False

def verify_dimensions():
    """Kiểm tra dimension tables sau khi ETL"""
    try:
        with engine.connect() as conn:
            # Kiểm tra dim_customer
            customer_count = conn.execute(text("""
                SELECT COUNT(*) FROM dw.dim_customer
            """)).scalar()
            
            # Kiểm tra dim_restaurant
            restaurant_count = conn.execute(text("""
                SELECT COUNT(*) FROM dw.dim_restaurant
            """)).scalar()
            
            # Kiểm tra dim_product
            product_count = conn.execute(text("""
                SELECT COUNT(*) FROM dw.dim_product
            """)).scalar()
            
            # Kiểm tra dim_date
            date_count = conn.execute(text("""
                SELECT COUNT(*) FROM dw.dim_date
            """)).scalar()
            
            print("\n📊 Dimension Tables Summary:")
            print(f"   • Customers: {customer_count:,}")
            print(f"   • Restaurants: {restaurant_count:,}")
            print(f"   • Products: {product_count:,}")
            print(f"   • Dates: {date_count:,}")
            
    except Exception as e:
        print(f"⚠️  Warning: Could not verify dimensions: {e}")

def verify_facts():
    """Kiểm tra fact tables sau khi ETL"""
    try:
        with engine.connect() as conn:
            # Kiểm tra fact_orders
            orders_count = conn.execute(text("""
                SELECT COUNT(*) FROM dw.fact_orders
            """)).scalar()
            
            # Kiểm tra fact_reviews
            reviews_count = conn.execute(text("""
                SELECT COUNT(*) FROM dw.fact_reviews
            """)).scalar()
            
            # Kiểm tra fact_app_events
            events_count = conn.execute(text("""
                SELECT COUNT(*) FROM dw.fact_app_events
            """)).scalar()
            
            print("\n📈 Fact Tables Summary:")
            print(f"   • Orders: {orders_count:,}")
            print(f"   • Reviews: {reviews_count:,}")
            print(f"   • App Events: {events_count:,}")
            print(f"   • Total Facts: {orders_count + reviews_count + events_count:,}")
            
    except Exception as e:
        print(f"⚠️  Warning: Could not verify facts: {e}")

def run_data_quality_checks():
    """Chạy các kiểm tra chất lượng dữ liệu"""
    print("\n🔍 Running Data Quality Checks...")
    
    try:
        with engine.connect() as conn:
            # Check 1: Orphaned records in fact tables
            orphaned_orders = conn.execute(text("""
                SELECT COUNT(*) FROM dw.fact_orders fo
                WHERE NOT EXISTS (
                    SELECT 1 FROM dw.dim_customer dc 
                    WHERE dc.customer_key = fo.customer_key
                )
            """)).scalar()
            
            if orphaned_orders > 0:
                print(f"   ⚠️  WARNING: {orphaned_orders} orders without customer reference")
            else:
                print(f"   ✅ All orders have valid customer references")
            
            # Check 2: Customers with multiple sources
            multi_source = conn.execute(text("""
                SELECT customer_id, COUNT(DISTINCT customer_source) as source_count
                FROM dw.dim_customer
                GROUP BY customer_id
                HAVING COUNT(DISTINCT customer_source) > 1
            """)).fetchall()
            
            if multi_source:
                print(f"   ⚠️  WARNING: {len(multi_source)} customers with multiple sources")
            else:
                print(f"   ✅ All customers have single source")
            
            # Check 3: NULL values in critical fields
            null_totals = conn.execute(text("""
                SELECT COUNT(*) FROM dw.fact_orders
                WHERE total_amount IS NULL OR total_amount = 0
            """)).scalar()
            
            if null_totals > 0:
                print(f"   ⚠️  WARNING: {null_totals} orders with NULL/zero total")
            else:
                print(f"   ✅ All orders have valid totals")
                
    except Exception as e:
        print(f"   ❌ Data quality check failed: {e}")

def main():
    print("="*60)
    print("🏗️  DATA WAREHOUSE ETL PIPELINE")
    print("="*60)
    
    # Verify schema
    if not verify_schema():
        print("\n❌ Pipeline aborted: Schema verification failed")
        sys.exit(1)
    
    print("\n" + "="*60)
    print("📦 Starting ETL Jobs...")
    print("="*60 + "\n")
    
    # Track success/failure
    results = {
        'customer': False,
        'orders': False,
        'reviews': False,
        'events': False
    }
    
    # 1. Load Customer Dimension (master)
    try:
        print("\n" + "-"*60)
        customer_main()
        results['customer'] = True
    except Exception as e:
        print(f"❌ Customer ETL failed: {e}")
        import traceback
        traceback.print_exc()
    
    # 2. Load Orders Fact
    try:
        print("\n" + "-"*60)
        orders_main()
        results['orders'] = True
    except Exception as e:
        print(f"❌ Orders ETL failed: {e}")
        import traceback
        traceback.print_exc()
    
    # 3. Load Reviews Fact
    try:
        print("\n" + "-"*60)
        reviews_main()
        results['reviews'] = True
    except Exception as e:
        print(f"❌ Reviews ETL failed: {e}")
        import traceback
        traceback.print_exc()
    
    # 4. Load Events Fact
    try:
        print("\n" + "-"*60)
        events_main()
        results['events'] = True
    except Exception as e:
        print(f"❌ Events ETL failed: {e}")
        import traceback
        traceback.print_exc()
    
    # Summary
    print("\n" + "="*60)
    print("📊 ETL PIPELINE SUMMARY")
    print("="*60)
    
    success_count = sum(results.values())
    total_count = len(results)
    
    for job, success in results.items():
        status = "✅ SUCCESS" if success else "❌ FAILED"
        print(f"   {job.title():15} : {status}")
    
    print(f"\n   Total: {success_count}/{total_count} jobs completed successfully")
    
    # Verification
    if success_count > 0:
        verify_dimensions()
        verify_facts()
        run_data_quality_checks()
    
    print("\n" + "="*60)
    if success_count == total_count:
        print("✅ ALL ETL JOBS COMPLETED SUCCESSFULLY!")
    else:
        print(f"⚠️  PIPELINE COMPLETED WITH {total_count - success_count} FAILURES")
    print("="*60 + "\n")
    
    return success_count == total_count

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)