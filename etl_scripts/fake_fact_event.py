import psycopg2
import random
from datetime import datetime, timedelta
from itertools import count
from collections import Counter

# =========================================
# 1. PostgreSQL connection config
# =========================================
DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "database": "food_delivery_dw",
    "user": "admin",
    "password": "123456"
}

# =========================================
# 2. Data generation config
# =========================================
NUM_USERS = 1000                # Tăng số user để tăng record
MAX_SESSIONS_PER_USER = 6       # Tăng số session
BATCH_SIZE = 2000
TARGET_PURCHASE_COUNT = 21321   # Mục tiêu purchase cao hơn

# -----------------------------
#  Funnel thực tế hơn
# -----------------------------
COHORTS = {
    "high_intent": {
        "prob_product_view_given_page": 0.75,  # 75% xem chi tiết
        "prob_add_given_product_view": 0.55,   # 55% thêm vào giỏ
        "prob_purchase_given_add": 0.45        # 45% mua hàng
    },
    "medium_intent": {
        "prob_product_view_given_page": 0.65,
        "prob_add_given_product_view": 0.45,
        "prob_purchase_given_add": 0.35
    },
    "low_intent": {
        "prob_product_view_given_page": 0.5,
        "prob_add_given_product_view": 0.3,
        "prob_purchase_given_add": 0.2
    }
}

COHORT_DISTRIBUTION = [
    ("high_intent", 0.3),
    ("medium_intent", 0.5),
    ("low_intent", 0.2)
]

PRODUCT_POOL = [f"prod_{i:04d}" for i in range(1000, 1100)]

_user_counter = count(1)
def make_user_sk(i):
    return f"CLK_U{int(i)}"

def choose_cohort():
    r = random.random()
    cum = 0.0
    for cohort, p in COHORT_DISTRIBUTION:
        cum += p
        if r <= cum:
            return cohort
    return COHORT_DISTRIBUTION[-1][0]

def random_session_start():
    start_date = datetime(2024, 10, 1)
    end_date = datetime(2025, 1, 31, 23, 59, 59)
    delta = end_date - start_date
    rand_seconds = random.randint(0, int(delta.total_seconds()))
    return start_date + timedelta(seconds=rand_seconds)

# =========================================
# 3. Event generation per session
# =========================================
def generate_session_events(user_sk, sessionid, cohort, session_start):
    events = []
    current_ts = session_start

    # login
    if random.random() < 0.8:
        events.append((user_sk, sessionid, current_ts.strftime("%Y-%m-%d %H:%M:%S"), "login", None, None, None))

    # page_view nhiều hơn rõ rệt
    page_views = random.choices([3, 5, 7, 10, 12, 15], weights=[5, 15, 25, 30, 15, 10])[0]

    for _ in range(page_views):
        current_ts += timedelta(seconds=random.randint(10, 60))
        events.append((user_sk, sessionid, current_ts.strftime("%Y-%m-%d %H:%M:%S"), "page_view", None, None, None))

        if random.random() < 0.3:
            current_ts += timedelta(seconds=random.randint(1, 10))
            events.append((user_sk, sessionid, current_ts.strftime("%Y-%m-%d %H:%M:%S"), "click", None, None, None))

        # product view
        if random.random() < COHORTS[cohort]["prob_product_view_given_page"]:
            current_ts += timedelta(seconds=random.randint(2, 20))
            productid = random.choice(PRODUCT_POOL)
            events.append((user_sk, sessionid, current_ts.strftime("%Y-%m-%d %H:%M:%S"), "product_view", productid, None, None))

            # add to cart
            if random.random() < COHORTS[cohort]["prob_add_given_product_view"]:
                current_ts += timedelta(seconds=random.randint(5, 60))
                events.append((user_sk, sessionid, current_ts.strftime("%Y-%m-%d %H:%M:%S"), "add_to_cart", productid, None, None))

                # purchase
                if random.random() < COHORTS[cohort]["prob_purchase_given_add"]:
                    current_ts += timedelta(minutes=random.randint(1, 60))
                    amount = round(random.uniform(20.0, 600.0), 2)
                    outcome = "success" if random.random() < 0.9 else "fail"
                    events.append((user_sk, sessionid, current_ts.strftime("%Y-%m-%d %H:%M:%S"), "purchase", productid, amount, outcome))

    # logout
    if random.random() < 0.7:
        current_ts += timedelta(seconds=random.randint(10, 120))
        events.append((user_sk, sessionid, current_ts.strftime("%Y-%m-%d %H:%M:%S"), "logout", None, None, None))

    return events

# =========================================
# 4. Generate all data
# =========================================
def generate_fake_data():
    all_events = []
    for i in range(1, NUM_USERS + 1):
        user_sk = make_user_sk(i)
        cohort = choose_cohort()
        sessions = random.randint(2, MAX_SESSIONS_PER_USER)
        for _ in range(sessions):
            sessionid = random.randint(100000, 999999)
            start = random_session_start()
            all_events.extend(generate_session_events(user_sk, sessionid, cohort, start))
    random.shuffle(all_events)
    return all_events

# =========================================
# 5. Adjust to target purchase count
# =========================================
def adjust_to_target(events, target_purchase):
    cnt = Counter([e[3] for e in events])
    current_purchase = cnt.get("purchase", 0)
    print(f"Current purchases: {current_purchase}")

    if current_purchase == target_purchase:
        print("✅ Already matches target")
        return events

    elif current_purchase < target_purchase:
        diff = target_purchase - current_purchase
        print(f"⬆ Need {diff} more purchases → adding them...")
        added = []
        for _ in range(diff):
            user_sk = make_user_sk(random.randint(1, NUM_USERS))
            sessionid = random.randint(100000, 999999)
            ts = random_session_start()
            productid = random.choice(PRODUCT_POOL)
            amount = round(random.uniform(20.0, 600.0), 2)
            added.append((user_sk, sessionid, ts.strftime("%Y-%m-%d %H:%M:%S"), "purchase", productid, amount, "success"))
        events.extend(added)
        print(f"✅ Added {len(added)} new purchase events.")

    else:
        diff = current_purchase - target_purchase
        print(f"⬇ Need to remove {diff} purchases → trimming randomly...")
        purchases = [e for e in events if e[3] == "purchase"]
        to_remove = set(random.sample(range(len(purchases)), diff))
        filtered = []
        removed = 0
        for e in events:
            if e[3] == "purchase":
                if removed in to_remove:
                    removed += 1
                    continue
                removed += 1
            filtered.append(e)
        events = filtered
        print(f"✅ Removed {diff} purchase events.")

    random.shuffle(events)
    return events

# =========================================
# 6. Insert to Postgres
# =========================================
def insert_into_db(events):
    conn = None
    inserted = 0
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        cur = conn.cursor()
        sql = """
            INSERT INTO dw.fact_app_events
            (user_sk, sessionid, timestamp, event_name, productid, amount, outcome)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """
        for i in range(0, len(events), BATCH_SIZE):
            chunk = events[i:i+BATCH_SIZE]
            cur.executemany(sql, chunk)
            conn.commit()
            inserted += len(chunk)
            print(f"Inserted batch: {len(chunk)} (total {inserted})")
        cur.close()
        print(f"✅ Done inserting {inserted} rows.")
    except Exception as e:
        print("❌ Insert error:", e)
    finally:
        if conn:
            conn.close()

# =========================================
# 7. MAIN
# =========================================
if __name__ == "__main__":
    print("Generating fake events...")
    ev = generate_fake_data()

    cnt = Counter([e[3] for e in ev])
    print("Before adjust:", cnt)

    ev = adjust_to_target(ev, TARGET_PURCHASE_COUNT)

    cnt2 = Counter([e[3] for e in ev])
    print("After adjust:", cnt2)

    print("Inserting into DB...")
    insert_into_db(ev)
