from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List
import asyncpg
import os
import json
import asyncio

app = FastAPI()

# --- CORS CONFIGURATION ---
origins = [
    "http://localhost:4200",
    "http://127.0.0.1:4200",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- 2-STORE DATABASE CONFIGURATION ---
DB_CONFIG = {
    # Region A (Phoenix)
    "store_1_primary": "postgresql://admin:password@store_1_primary:5432/store_db",
    "store_1_replica": "postgresql://admin:password@store_1_replica:5432/store_db",
    "distributor_a":   "postgresql://root@distributor_a:26257/defaultdb",

    # Region B (New York)
    "store_2_primary": "postgresql://admin:password@store_2_primary:5432/store_db",
    "store_2_replica": "postgresql://admin:password@store_2_replica:5432/store_db",
    "distributor_b":   "postgresql://root@distributor_b:26258/defaultdb",
}

# Map ID 1 -> Store 1, ID 2 -> Store 2
SHARD_MAP = {
    1: {"primary": "store_1_primary", "replica": "store_1_replica", "distributor": "distributor_a", "region": "Phoenix"},
    2: {"primary": "store_2_primary", "replica": "store_2_replica", "distributor": "distributor_b", "region": "New York"}
}

POOLS = {}

# --- FULL MENU (Matched to Angular) ---
MENU = {
    "Classic Burger Meal": {"Burger Patty": 1, "Buns": 1, "Lettuce Leaf": 1, "Fries": 1},
    "Spicy Chicken Burger": {"Chicken Patty": 1, "Buns": 1, "Lettuce Leaf": 1, "Spicy Sauce": 1},
    "Veggie Burger": {"Veg Patty": 1, "Buns": 1, "Lettuce Leaf": 1, "Tomato Slice": 1, "Onion Slice": 1},
    "Double Cheese Burger": {"Burger Patty": 2, "Buns": 1, "Lettuce Leaf": 1, "Cheese Slice": 2},
    "Garden Salad": {"Salad Mix": 1, "Tomato Slice": 2, "Cucumber Slice": 4, "Salad Dressing Packet": 1},
    "Grilled Chicken Salad": {"Salad Mix": 1, "Tomato Slice": 2, "Grilled Chicken Strips": 1, "Salad Dressing Packet": 1},
    "Chicken Wrap": {"Tortilla Wrap": 1, "Grilled Chicken Strips": 1, "Lettuce Leaf": 1, "Mayo": 1},
    "Fries": {"Fries": 1, "Ketchup Packet": 2},
    "Onion Rings": {"Onion Rings": 1, "Ketchup Packet": 1},
    "Chicken Nuggets 6pc": {"Nugget Piece": 6, "Ketchup Packet": 1},
    "Chicken Nuggets 10pc": {"Nugget Piece": 10, "Ketchup Packet": 2}
}

RESTOCK_THRESHOLD = 10 
RESTOCK_AMOUNT = 50

class OrderItem(BaseModel):
    mealName: str
    quantity: int

@app.on_event("startup")
async def startup():
    print("🔌 Connecting to 2-Store System...")
    for name, url in DB_CONFIG.items():
        try:
            POOLS[name] = await asyncpg.create_pool(url)
            print(f"   ✅ Connected to {name}")
        except Exception as e:
            print(f"   ❌ Failed to connect to {name}: {e}")

@app.on_event("shutdown")
async def shutdown():
    for pool in POOLS.values(): await pool.close()

# --- HELPER: Log to Distributor DB ---
async def log_restock(dist_name, store_node, ingredient, qty, status):
    try:
        pool = POOLS[dist_name]
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO restock_history (store_node, ingredient, quantity, status) VALUES ($1, $2, $3, $4)",
                store_node, ingredient, qty, status
            )
    except Exception as e:
        print(f"⚠️ Failed to write restock log: {e}")

# --- HELPER: Analytics ---
async def push_analytics(distributor_name: str, store_id: int, ingredients: dict):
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
    except Exception as e:
        print(f"⚠️ Analytics Lag: {e}")

# --- FEATURE 03: 2PC Restock ---
async def perform_2pc_restock(store_pool, dist_name, ingredient, qty):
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

        dist_row = await dist_conn.fetchrow("SELECT available_stock FROM distributor_inventory WHERE ingredient_name=$1 FOR UPDATE", ingredient)
        if not dist_row or dist_row['available_stock'] < qty: raise Exception("Distributor Empty")
        
        await store_conn.execute("SELECT current_quantity FROM store_ingredients WHERE ingredient_name=$1 FOR UPDATE", ingredient)
        await dist_conn.execute("UPDATE distributor_inventory SET available_stock = available_stock - $1 WHERE ingredient_name=$2", qty, ingredient)
        await store_conn.execute("UPDATE store_ingredients SET current_quantity = current_quantity + $1 WHERE ingredient_name=$2", qty, ingredient)
        
        await dist_tx.commit()
        await store_tx.commit()
        
        # Log success
        await log_restock(dist_name, "Store_Primary", ingredient, qty, "SUCCESS")
        
        print(f"✅ 2PC COMMIT: Restock successful for {ingredient}.")
        return True
    except Exception as e:
        print(f"❌ 2PC ABORT: {e}")
        if 'dist_tx' in locals(): await dist_tx.rollback()
        if 'store_tx' in locals(): await store_tx.rollback()
        return False
    finally:
        await dist_pool.release(dist_conn)
        await store_pool.release(store_conn)

# --- MAIN ORDER ENDPOINT ---
@app.post("/order/{store_id}")
async def place_order(store_id: int, items: List[OrderItem], background_tasks: BackgroundTasks):
    if store_id not in SHARD_MAP: raise HTTPException(404, "Invalid Store ID")
    shard = SHARD_MAP[store_id]
    
    try:
        primary_pool = POOLS[shard["primary"]]
        replica_pool = POOLS[shard["replica"]]
    except KeyError:
        raise HTTPException(503, "Store Shard Down")

    total_ingredients_needed = {}
    for item in items:
        if item.mealName not in MENU:
            print(f"⚠️ Warning: Item '{item.mealName}' not in MENU configuration.")
            continue 
        
        recipe = MENU[item.mealName]
        for ing, qty_per_meal in recipe.items():
            total_needed = qty_per_meal * item.quantity
            total_ingredients_needed[ing] = total_ingredients_needed.get(ing, 0) + total_needed

    if not total_ingredients_needed:
        raise HTTPException(400, "No valid items in order")

    # Pre-check and Restock
    async with primary_pool.acquire() as conn:
        for ing, qty_needed in total_ingredients_needed.items():
            row = await conn.fetchrow("SELECT current_quantity FROM store_ingredients WHERE ingredient_name=$1", ing)
            curr = row['current_quantity'] if row else 0
            
            if curr < (qty_needed + RESTOCK_THRESHOLD):
                print(f"⚠️ Low stock on {ing}. Triggering 2PC...")
                success = await perform_2pc_restock(primary_pool, shard["distributor"], ing, RESTOCK_AMOUNT)
                if not success and curr < qty_needed:
                    raise HTTPException(503, f"Insufficient stock for {ing} and Restock Failed")

    # Execute Sale
    try:
        # Primary
        async with primary_pool.acquire() as p_conn:
            async with p_conn.transaction():
                for ing, qty in total_ingredients_needed.items():
                    await p_conn.execute("UPDATE store_ingredients SET current_quantity = current_quantity - $1 WHERE ingredient_name=$2", qty, ing)
                
                cart_json = json.dumps([item.dict() for item in items])
                await p_conn.execute("INSERT INTO store_orders (store_id, order_details, status) VALUES ($1, $2, 'COMPLETED')", store_id, cart_json)

        # Replica (Sync)
        async with replica_pool.acquire() as r_conn:
            for ing, qty in total_ingredients_needed.items():
                await r_conn.execute("UPDATE store_ingredients SET current_quantity = current_quantity - $1 WHERE ingredient_name=$2", qty, ing)
        
        background_tasks.add_task(push_analytics, shard["distributor"], store_id, total_ingredients_needed)

        return {"status": "success", "store_id": store_id, "shard": shard["region"], "items_processed": len(items)}

    except Exception as e:
        print(f"Transaction Failed: {e}")
        raise HTTPException(500, f"Transaction Failed: {str(e)}")

# --- UTILS ---
@app.get("/inventory/{node_name}")
async def get_inventory(node_name: str):
    if node_name not in POOLS: raise HTTPException(404, "Node not connected")
    pool = POOLS[node_name]
    is_dist = "distributor" in node_name
    table, col = ("distributor_inventory", "available_stock") if is_dist else ("store_ingredients", "current_quantity")
    
    try:
        async with pool.acquire() as conn:
            rows = await conn.fetch(f"SELECT ingredient_name, {col} as q FROM {table} ORDER BY ingredient_name")
            return {node_name: {r['ingredient_name']: r['q'] for r in rows}}
    except Exception as e:
        return {"error": str(e)}

@app.get("/distributor/logs/{dist_name}")
async def get_distributor_logs(dist_name: str):
    if dist_name not in POOLS: return []
    try:
        pool = POOLS[dist_name]
        async with pool.acquire() as conn:
            rows = await conn.fetch("SELECT * FROM restock_history ORDER BY timestamp DESC LIMIT 20")
            result = []
            for row in rows:
                r = dict(row)
                r['timestamp'] = str(r['timestamp'])
                result.append(r)
            return result
    except: return []

@app.post("/debug/set_stock/{node_name}")
async def set_stock(node_name: str, ingredient: str, qty: int):
    pool = POOLS.get(node_name)
    if not pool: return {"error": "Node not found"}
    is_dist = "distributor" in node_name
    table, col = ("distributor_inventory", "available_stock") if is_dist else ("store_ingredients", "current_quantity")
    async with pool.acquire() as conn:
        await conn.execute(f"UPDATE {table} SET {col} = $1 WHERE ingredient_name = $2", qty, ingredient)
    return {"status": "updated", "node": node_name, "qty": qty} 