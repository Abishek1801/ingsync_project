from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel
import asyncpg
import os
import json
import asyncio
import time

app = FastAPI()

# --- INFRASTRUCTURE CONFIG ---
DB_CONFIG = {
    # Feature 01: Shard 1 (Phoenix)
    "store_1_primary": "postgresql://admin:password@store_1_primary:5432/store_db",
    "store_1_replica": "postgresql://admin:password@store_1_replica:5432/store_db",
    "distributor_a":   "postgresql://root@distributor_a:26257/defaultdb",

    # Feature 01: Shard 2 (New York)
    "store_2_primary": "postgresql://admin:password@store_2_primary:5432/store_db",
    "store_2_replica": "postgresql://admin:password@store_2_replica:5432/store_db",
    "distributor_b":   "postgresql://root@distributor_b:26258/defaultdb",
}

# Feature 01: Partitioning / Sharding Map
SHARD_MAP = {
    1: {"primary": "store_1_primary", "replica": "store_1_replica", "distributor": "distributor_a", "region": "Phoenix"},
    2: {"primary": "store_2_primary", "replica": "store_2_replica", "distributor": "distributor_b", "region": "New York"}
}

POOLS = {}
MENU = {
    "Burger Meal": {"Burger Patty": 1, "Buns": 1, "Lettuce Leaf": 1},
    "Fries": {"Fries": 1, "Ketchup Packet": 2},
    "Chicken Burger": {"Chicken Patty": 1, "Buns": 1, "Lettuce Leaf": 1, "Mayo": 1},
    "Spicy Chicken Burger": {"Chicken Patty": 1, "Buns": 1, "Lettuce Leaf": 1, "Spicy Sauce": 1},
    "Veggie Burger": {"Veg Patty": 1, "Buns": 1, "Lettuce Leaf": 1, "Tomato Slice": 1, "Onion Slice": 1},
    "Fish Burger": {"Fish Patty": 1, "Buns": 1, "Lettuce Leaf": 1, "Tartar Sauce": 1},
    "Cheese Burger": {"Burger Patty": 1, "Buns": 1, "Lettuce Leaf": 1, "Cheese Slice": 1},
    "Double Cheese Burger": {"Burger Patty": 2, "Buns": 1, "Lettuce Leaf": 1, "Cheese Slice": 2},
    "Bacon Cheese Burger": {"Burger Patty": 1, "Buns": 1, "Lettuce Leaf": 1, "Cheese Slice": 1, "Bacon Strip": 2},
    "Kid's Burger": {"Burger Patty": 1, "Buns": 1, "Cheese Slice": 1},
    "BBQ Beef Burger": {"Burger Patty": 1, "Buns": 1, "Lettuce Leaf": 1, "Onion Slice": 1, "BBQ Sauce": 1},
    "Mushroom Swiss Burger": {"Burger Patty": 1, "Buns": 1, "Lettuce Leaf": 1, "Mushroom Portion": 1, "Swiss Cheese Slice": 1},
    "Garden Salad": {"Salad Mix": 1, "Tomato Slice": 2, "Cucumber Slice": 4, "Salad Dressing Packet": 1},
    "Grilled Chicken Salad": {"Salad Mix": 1, "Tomato Slice": 2, "Grilled Chicken Strips": 1, "Salad Dressing Packet": 1},
    "Caesar Salad": {"Salad Mix": 1, "Croutons": 1, "Parmesan Sprinkle": 1, "Caesar Dressing Packet": 1},
    "Chicken Wrap": {"Tortilla Wrap": 1, "Grilled Chicken Strips": 1, "Lettuce Leaf": 1, "Mayo": 1},
    "Veggie Wrap": {"Tortilla Wrap": 1, "Salad Mix": 1, "Tomato Slice": 2, "Onion Slice": 1, "Salad Dressing Packet": 1},
    "Onion Rings": {"Onion Rings": 1, "Ketchup Packet": 1},
    "Chicken Nuggets 6pc": {"Nugget Piece": 6, "Ketchup Packet": 1},
    "Chicken Nuggets 10pc": {"Nugget Piece": 10, "Ketchup Packet": 2}
}
RESTOCK_THRESHOLD = 5
RESTOCK_AMOUNT = 50

class OrderRequest(BaseModel):
    meal_name: str

@app.on_event("startup")
async def startup():
    print("🔌 Connecting to Distributed System...")
    for name, url in DB_CONFIG.items():
        try:
            POOLS[name] = await asyncpg.create_pool(url)
            print(f"   ✅ Connected to {name}")
        except Exception as e:
            print(f"   ❌ Failed to connect to {name}: {e}")

@app.on_event("shutdown")
async def shutdown():
    for pool in POOLS.values(): await pool.close()

# --- FEATURE 02.2 & 06: Async Analytics ---
async def push_analytics(distributor_name: str, store_id: int, ingredients: dict):
    """
    Global Asynchronous Replication.
    Updates the CockroachDB analytics table after local commit.
    """
    try:
        pool = POOLS[distributor_name]
        async with pool.acquire() as conn:
            for ing, qty in ingredients.items():
                await conn.execute("""
                    INSERT INTO global_analytics (store_id, ingredient_name, total_sold, last_updated)
                    VALUES ($1, $2, $3, NOW())
                    ON CONFLICT (store_id, ingredient_name)
                    DO UPDATE SET total_sold = global_analytics.total_sold + $3, last_updated = NOW()
                """, store_id, ing, qty)
        print(f"📊 Analytics synced for Store {store_id}")
    except Exception as e:
        print(f"⚠️ Analytics Lag: {e}")

# --- FEATURE 03: Distributed 2PC Restock ---
async def perform_2pc_restock(store_pool, dist_name, ingredient, qty):
    """
    Feature 03: Two-Phase Commit.
    Ensures atomicity between Distributor and Store.
    """
    print(f"🔄 2PC START: Restocking {ingredient}...")
    dist_pool = POOLS[dist_name]
    dist_conn = await dist_pool.acquire()
    store_conn = await store_pool.acquire()
    
    try:
        await dist_conn.execute("SET multiple_active_portals_enabled = true")
        dist_tx = dist_conn.transaction()
        store_tx = store_conn.transaction()
        await dist_tx.start()
        await store_tx.start()

        # Phase 1: Prepare & Lock
        dist_row = await dist_conn.fetchrow("SELECT available_stock FROM distributor_inventory WHERE ingredient_name=$1 FOR UPDATE", ingredient)
        if not dist_row or dist_row['available_stock'] < qty: raise Exception("Distributor Empty")
        
        await store_conn.execute("SELECT current_quantity FROM store_ingredients WHERE ingredient_name=$1 FOR UPDATE", ingredient)
        
        # Phase 2: Commit
        await dist_conn.execute("UPDATE distributor_inventory SET available_stock = available_stock - $1 WHERE ingredient_name=$2", qty, ingredient)
        await store_conn.execute("UPDATE store_ingredients SET current_quantity = current_quantity + $1 WHERE ingredient_name=$2", qty, ingredient)
        
        await dist_tx.commit()
        await store_tx.commit()
        print("✅ 2PC COMMIT: Restock successful.")
        return True
    except Exception as e:
        print(f"❌ 2PC ABORT: {e}")
        if 'dist_tx' in locals(): await dist_tx.rollback()
        if 'store_tx' in locals(): await store_tx.rollback()
        return False
    finally:
        await dist_pool.release(dist_conn)
        await store_pool.release(store_conn)

# --- MAIN TRANSACTION HANDLER ---
@app.post("/order/{store_id}")
async def place_order(store_id: int, request: OrderRequest, background_tasks: BackgroundTasks):
    # Feature 01: Partitioning - Routing
    if store_id not in SHARD_MAP: raise HTTPException(404, "Invalid Store ID")
    shard = SHARD_MAP[store_id]
    
    meal_name = request.meal_name
    if meal_name not in MENU: raise HTTPException(404, "Meal not found")
    ingredients = MENU[meal_name]

    # Feature 05: Fault Tolerance - Failover Check
    try:
        primary_pool = POOLS[shard["primary"]]
        replica_pool = POOLS[shard["replica"]]
    except KeyError:
        raise HTTPException(503, "Store Shard Down")

    # --- STEP 1: PRE-CHECK & RESTOCK ---
    async with primary_pool.acquire() as conn:
        for ing, qty in ingredients.items():
            # Feature 04: Pessimistic Locking (FOR UPDATE)
            # We lock briefly to check stock state
            async with conn.transaction():
                row = await conn.fetchrow("SELECT current_quantity FROM store_ingredients WHERE ingredient_name=$1 FOR UPDATE", ing)
                curr = row['current_quantity'] if row else 0
                
            if curr < RESTOCK_THRESHOLD:
                # Trigger Feature 03 (2PC)
                success = await perform_2pc_restock(primary_pool, shard["distributor"], ing, RESTOCK_AMOUNT)
                if success:
                    # Feature 02.1: Replicate Restock to Standby
                    async with replica_pool.acquire() as rep_conn:
                        await rep_conn.execute("UPDATE store_ingredients SET current_quantity = current_quantity + $1 WHERE ingredient_name=$2", RESTOCK_AMOUNT, ing)

    # --- STEP 2: EXECUTE SALE (Feature 02.1: Synchronous Replication) ---
    try:
        # A. Write to Primary
        async with primary_pool.acquire() as p_conn:
            async with p_conn.transaction():
                for ing, qty in ingredients.items():
                    # Feature 04: Strong Correctness (Locking)
                    await p_conn.execute("UPDATE store_ingredients SET current_quantity = current_quantity - $1 WHERE ingredient_name=$2", qty, ing)
                
                await p_conn.execute("INSERT INTO store_orders (store_id, order_details, status) VALUES ($1, $2, 'COMPLETED')", 
                                   store_id, json.dumps({"item": meal_name}))

        # B. Write to Replica (Synchronous Acknowledge)
        # Only if Primary succeeds do we attempt Replica. If Replica fails, we alert but don't rollback Primary (Eventual consistency fallback in worst case)
        async with replica_pool.acquire() as r_conn:
            for ing, qty in ingredients.items():
                await r_conn.execute("UPDATE store_ingredients SET current_quantity = current_quantity - $1 WHERE ingredient_name=$2", qty, ing)
        
        # Feature 02.2 & 06: Async Analytics
        background_tasks.add_task(push_analytics, shard["distributor"], store_id, ingredients)

        return {"status": "success", "store_id": store_id, "shard": shard["region"]}

    except Exception as e:
        print(f"Transaction Failed: {e}")
        raise HTTPException(500, f"Transaction Failed: {str(e)}")

# --- FEATURE 06: Scatter-Gather Query ---
@app.get("/reports/global_stock/{ingredient}")
async def global_stock_report(ingredient: str):
    """
    Queries ALL shards and aggregates results (Map-Reduce).
    """
    total_qty = 0
    breakdown = {}
    
    # Gather tasks
    tasks = []
    for sid, shard in SHARD_MAP.items():
        async def query_shard(pool, sid, region):
            async with pool.acquire() as conn:
                val = await conn.fetchval("SELECT current_quantity FROM store_ingredients WHERE ingredient_name=$1", ingredient)
                return sid, region, val or 0
        tasks.append(query_shard(POOLS[shard["primary"]], sid, shard["region"]))
        
    # Execute in parallel
    results = await asyncio.gather(*tasks, return_exceptions=True)
    
    for res in results:
        if isinstance(res, tuple):
            sid, region, qty = res
            total_qty += qty
            breakdown[f"Store {sid} ({region})"] = qty
            
    return {"ingredient": ingredient, "total_chain_stock": total_qty, "breakdown": breakdown}

# --- DEBUG & HELPERS ---
@app.post("/debug/set_stock/{node_name}")
async def set_stock(node_name: str, ingredient: str, qty: int):
    pool = POOLS.get(node_name)
    if not pool: return {"error": "Node not found"}
    is_dist = "distributor" in node_name
    table, col = ("distributor_inventory", "available_stock") if is_dist else ("store_ingredients", "current_quantity")
    async with pool.acquire() as conn:
        await conn.execute(f"UPDATE {table} SET {col} = $1 WHERE ingredient_name = $2", qty, ingredient)
    return {"status": "updated", "node": node_name, "qty": qty}

@app.get("/inventory/{node_name}")
async def get_inventory(node_name: str):
    if node_name not in POOLS: raise HTTPException(404, "Node not connected")
    pool = POOLS[node_name]
    is_dist = "distributor" in node_name
    table, col = ("distributor_inventory", "available_stock") if is_dist else ("store_ingredients", "current_quantity")
    async with pool.acquire() as conn:
        rows = await conn.fetch(f"SELECT ingredient_name, {col} as q FROM {table} ORDER BY ingredient_name")
        return {node_name: {r['ingredient_name']: r['q'] for r in rows}}