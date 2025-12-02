from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel
import asyncpg
import os
import json
import asyncio

app = FastAPI()

# --- DATABASE CONFIGURATION ---
DB_CONFIG = {
    # REGION A
    "distributor_a": "postgresql://root@distributor_a:26257/defaultdb",
    "store_1": "postgresql://admin:password@store_db_1:5432/store_db",
    "store_2": "postgresql://admin:password@store_db_2:5432/store_db",
    
    # REGION B
    "distributor_b": "postgresql://root@distributor_b:26258/defaultdb",
    "store_3": "postgresql://admin:password@store_db_3:5432/store_db",
    "store_4": "postgresql://admin:password@store_db_4:5432/store_db",
}

# --- REGION TOPOLOGY ---
REGION_MAP = {
    "Region A": {
        "primary": "store_1",
        "secondary": "store_2",
        "distributor": "distributor_a"
    },
    "Region B": {
        "primary": "store_3",
        "secondary": "store_4",
        "distributor": "distributor_b"
    }
}

# Connection Pools Container
POOLS = {}

# --- MENU (Inserted from your file) ---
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
    print("🔌 Connecting to all databases...")
    for name, url in DB_CONFIG.items():
        try:
            POOLS[name] = await asyncpg.create_pool(url)
            print(f"   ✅ Connected to {name}")
        except Exception as e:
            print(f"   ❌ Failed to connect to {name}: {e}")

@app.on_event("shutdown")
async def shutdown():
    for name, pool in POOLS.items():
        await pool.close()

# --- HELPER: Failover Logic ---
async def get_active_store_connection(region_name: str):
    """
    Tries Primary. If failed, Tries Secondary.
    Returns: (connection object, store_name, distributor_name)
    """
    topology = REGION_MAP.get(region_name)
    if not topology:
        raise HTTPException(status_code=404, detail="Region not found")

    distributor = topology["distributor"]
    
    # Try Primary
    primary_name = topology["primary"]
    try:
        conn = await POOLS[primary_name].acquire()
        # Simple ping check
        await conn.fetchval("SELECT 1") 
        return conn, primary_name, distributor, POOLS[primary_name]
    except Exception as e:
        print(f"⚠️ PRIMARY {primary_name} DOWN! Switching to Secondary...")
    
    # Try Secondary
    secondary_name = topology["secondary"]
    try:
        conn = await POOLS[secondary_name].acquire()
        return conn, secondary_name, distributor, POOLS[secondary_name]
    except Exception as e:
        print(f"❌ ALL STORES IN {region_name} DOWN.")
        raise HTTPException(status_code=503, detail="Region Out of Service")

# --- 2PC RESTOCK ---
async def perform_2pc_restock(store_conn, store_name, dist_name, ingredient_name, quantity):
    print(f"🔄 2PC: Restocking {store_name} from {dist_name} for {ingredient_name}...")
    
    dist_pool = POOLS[dist_name]
    dist_conn = await dist_pool.acquire()
    
    try:
        await dist_conn.execute("SET multiple_active_portals_enabled = true")
        
        store_tx = store_conn.transaction()
        dist_tx = dist_conn.transaction()
        
        await store_tx.start()
        await dist_tx.start()

        # Phase 1: Lock & Check Distributor
        dist_row = await dist_conn.fetchrow(
            "SELECT available_stock FROM distributor_inventory WHERE ingredient_name = $1 FOR UPDATE",
            ingredient_name
        )
        if not dist_row or dist_row['available_stock'] < quantity:
            raise Exception("Distributor Empty")
            
        # Lock Store
        await store_conn.execute(
            "SELECT current_quantity FROM store_ingredients WHERE ingredient_name = $1 FOR UPDATE",
            ingredient_name
        )

        # Phase 2: Update
        await dist_conn.execute(
            "UPDATE distributor_inventory SET available_stock = available_stock - $1 WHERE ingredient_name = $2",
            quantity, ingredient_name
        )
        await store_conn.execute(
            "UPDATE store_ingredients SET current_quantity = current_quantity + $1 WHERE ingredient_name = $2",
            quantity, ingredient_name
        )

        await dist_tx.commit()
        await store_tx.commit()
        print(f"✅ 2PC Success: {store_name} restocked.")
        return True
    except Exception as e:
        print(f"❌ 2PC Failed: {e}")
        if 'dist_tx' in locals(): await dist_tx.rollback()
        if 'store_tx' in locals(): await store_tx.rollback()
        return False
    finally:
        await dist_pool.release(dist_conn)

# --- API: Place Order by Region ---
@app.post("/order/region/{region_name}")
async def place_order(region_name: str, request: OrderRequest):
    meal_name = request.meal_name
    if meal_name not in MENU:
        raise HTTPException(status_code=404, detail="Meal not found")
    
    required_ingredients = MENU[meal_name]
    
    # 1. Get Connection (Primary or Secondary?)
    conn, active_store, dist_name, active_pool = await get_active_store_connection(region_name)
    
    try:
        # 2. Check Stock & Restock (Using the active connection)
        async with conn.transaction():
            for ingredient, qty in required_ingredients.items():
                row = await conn.fetchrow("SELECT current_quantity FROM store_ingredients WHERE ingredient_name = $1", ingredient)
                current_qty = row['current_quantity'] if row else 0
                
                if current_qty < RESTOCK_THRESHOLD:
                    # Note: We pass 'conn' which is already inside a transaction block, 
                    # but 2PC needs distinct transaction control. 
                    # For simplicity in this demo, we exit the check loop to run 2PC then retry.
                    # (Simplified logic for project scope)
                    print(f"⚠️ Low stock: {ingredient}")
        
        # If we need restock, we do it outside the main order transaction logic to prevent deadlocks
        # Re-check and Restock loop
        async with active_pool.acquire() as r_conn:
            for ingredient, qty in required_ingredients.items():
                row = await r_conn.fetchrow("SELECT current_quantity FROM store_ingredients WHERE ingredient_name = $1", ingredient)
                curr = row['current_quantity'] if row else 0
                if curr < RESTOCK_THRESHOLD:
                    await perform_2pc_restock(r_conn, active_store, dist_name, ingredient, RESTOCK_AMOUNT)

        # 3. Final Sale
        async with conn.transaction():
            for ingredient, qty in required_ingredients.items():
                await conn.execute(
                    "UPDATE store_ingredients SET current_quantity = current_quantity - $1 WHERE ingredient_name = $2",
                    qty, ingredient
                )
            
            # Record Order
            order_details = json.dumps({"item": meal_name, "ingredients": required_ingredients})
            await conn.execute(
                "INSERT INTO store_orders (store_id, order_details, status) VALUES (1, $1, 'COMPLETED')",
                order_details
            )

        return {
            "status": "success", 
            "message": f"Prepared {meal_name}", 
            "served_by": active_store,
            "region": region_name
        }

    finally:
        # Always release the connection back to the pool
        await active_pool.release(conn)

# --- DEBUG: Kill Node ---
@app.post("/debug/kill/{store_name}")
async def kill_node(store_name: str):
    if store_name in POOLS:
        await POOLS[store_name].close()
        del POOLS[store_name] # Remove from pools to simulate crash
        return {"status": "killed", "node": store_name}
    return {"status": "not found"}

# --- INVENTORY VIEWER ---
@app.get("/inventory/{node_name}")
async def get_node_inventory(node_name: str):
    """
    Fetch inventory from any node: store_1, store_2, distributor_a, etc.
    """
    if node_name not in POOLS:
        raise HTTPException(status_code=404, detail=f"Node '{node_name}' not connected")
    
    # Determine which table and column to read based on the name
    is_distributor = "distributor" in node_name
    table_name = "distributor_inventory" if is_distributor else "store_ingredients"
    qty_col = "available_stock" if is_distributor else "current_quantity"
    
    try:
        pool = POOLS[node_name]
        async with pool.acquire() as conn:
            rows = await conn.fetch(f"SELECT ingredient_name, {qty_col} as qty FROM {table_name} ORDER BY ingredient_name")
            return {
                "node": node_name,
                "inventory": {row['ingredient_name']: row['qty'] for row in rows}
            }
    except Exception as e:
        return {"error": str(e)}
    
    # --- DEBUG: Manually Set Stock (To Force 2PC) ---
@app.post("/debug/set_stock/{node_name}")
async def set_stock(node_name: str, ingredient: str, qty: int):
    """
    Force updates the stock level of an ingredient.
    Usage: Call this to set 'Buns' to 1, then buy a burger to verify 2PC.
    """
    if node_name not in POOLS:
        raise HTTPException(status_code=404, detail="Node not found")
    
    # Determine table/column based on node type
    is_distributor = "distributor" in node_name
    table = "distributor_inventory" if is_distributor else "store_ingredients"
    col = "available_stock" if is_distributor else "current_quantity"
    
    try:
        pool = POOLS[node_name]
        async with pool.acquire() as conn:
            # Update the row
            result = await conn.execute(
                f"UPDATE {table} SET {col} = $1 WHERE ingredient_name = $2",
                qty, ingredient
            )
            return {"status": "updated", "node": node_name, "ingredient": ingredient, "new_qty": qty}
    except Exception as e:
        return {"error": str(e)}