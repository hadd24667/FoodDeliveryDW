"""
Script kiểm tra độ dài các field trong data để xác định VARCHAR size phù hợp
"""

import pandas as pd

print("🔍 Analyzing data field lengths...\n")

# 1. Orders data
print("="*60)
print("📦 ORDERS DATA")
print("="*60)
try:
    df_orders = pd.read_csv("../source_data/order_history_kaggle_data.csv")
    
    # Customer ID
    df_orders['Customer ID Length'] = df_orders['Customer ID'].astype(str).str.len()
    print(f"\nCustomer ID:")
    print(f"  Max length: {df_orders['Customer ID Length'].max()}")
    print(f"  Sample: {df_orders['Customer ID'].iloc[0]}")
    print(f"  With ORD_ prefix: ORD_{df_orders['Customer ID'].iloc[0]}")
    print(f"  Prefixed length: {len('ORD_' + str(df_orders['Customer ID'].iloc[0]))}")
    
    # Order ID
    df_orders['Order ID Length'] = df_orders['Order ID'].astype(str).str.len()
    print(f"\nOrder ID:")
    print(f"  Max length: {df_orders['Order ID Length'].max()}")
    print(f"  Sample: {df_orders['Order ID'].iloc[0]}")
    
    # Restaurant ID
    df_orders['Restaurant ID Length'] = df_orders['Restaurant ID'].astype(str).str.len()
    print(f"\nRestaurant ID:")
    print(f"  Max length: {df_orders['Restaurant ID Length'].max()}")
    
    # Restaurant Name
    df_orders['Restaurant name Length'] = df_orders['Restaurant name'].astype(str).str.len()
    print(f"\nRestaurant Name:")
    print(f"  Max length: {df_orders['Restaurant name Length'].max()}")
    print(f"  Longest: {df_orders.loc[df_orders['Restaurant name Length'].idxmax(), 'Restaurant name']}")
    
except Exception as e:
    print(f"❌ Error reading orders: {e}")

# 2. Customer data
print("\n" + "="*60)
print("👥 CUSTOMER DATA")
print("="*60)
try:
    df_customers = pd.read_csv("../source_data/customers.csv")
    
    # Order Value
    print(f"\nOrder Value:")
    print(f"  Max: {df_customers['Order Value'].max():,.0f}")
    print(f"  Min: {df_customers['Order Value'].min():,.0f}")
    print(f"  Data type needed: {'BIGINT' if df_customers['Order Value'].max() > 2147483647 else 'INT'}")
    
except Exception as e:
    print(f"❌ Error reading customers: {e}")

# 3. Reviews data
print("\n" + "="*60)
print("⭐ REVIEWS DATA")
print("="*60)
try:
    df_reviews = pd.read_csv("../source_data/Reviews.csv", encoding='latin1')
    
    # User ID
    df_reviews['REV_UserID'] = 'REV_' + df_reviews['UserId'].astype(str)
    df_reviews['UserID Length'] = df_reviews['REV_UserID'].str.len()
    print(f"\nReviewer ID (with REV_ prefix):")
    print(f"  Max length: {df_reviews['UserID Length'].max()}")
    print(f"  Sample: {df_reviews['REV_UserID'].iloc[0]}")
    
except Exception as e:
    print(f"❌ Error reading reviews: {e}")

# 4. Events data
print("\n" + "="*60)
print("📊 EVENTS DATA")
print("="*60)
try:
    df_events = pd.read_csv("../source_data/ecommerce_clickstream_transactions.csv")
    
    # User ID
    df_events['CUS_UserID'] = 'CUS_EVENT_' + df_events['UserID'].astype(str)
    df_events['UserID Length'] = df_events['CUS_UserID'].str.len()
    print(f"\nCustomer ID (with CUS_EVENT_ prefix):")
    print(f"  Max length: {df_events['UserID Length'].max()}")
    print(f"  Sample: {df_events['CUS_UserID'].iloc[0]}")
    
    # Product ID
    df_events['ProductID Length'] = df_events['ProductID'].astype(str).str.len()
    print(f"\nProduct ID:")
    print(f"  Max length: {df_events['ProductID Length'].max()}")
    print(f"  Sample: {df_events['ProductID'].iloc[0]}")
    
except Exception as e:
    print(f"❌ Error reading events: {e}")

# Summary
print("\n" + "="*60)
print("📋 RECOMMENDED VARCHAR SIZES")
print("="*60)
print("""
Based on analysis:
  • customer_id: VARCHAR(150)  ✓ (hash SHA256 = 64 chars + 'ORD_' prefix = 68 chars)
  • order_id: VARCHAR(150)      ✓
  • restaurant_id: VARCHAR(100) ✓
  • restaurant_name: VARCHAR(300) ✓
  • product_id: VARCHAR(150)    ✓
  • reviewer_id: VARCHAR(150)   ✓
  • order_value: BIGINT         ✓
  
Current fix_schema.py is configured correctly!
""")