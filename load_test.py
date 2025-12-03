import requests
import time
import random

MEALS = ["Burger Meal", "Fries", "Chicken Burger"]
STORES = [1, 2]

print("🚀 Starting Synthetic Load (TPC-H Style)...")
for i in range(50):
    store = random.choice(STORES)
    meal = random.choice(MEALS)
    try:
        res = requests.post(f"http://localhost:8000/order/{store}", json={"meal_name": meal})
        print(f"Order {i}: Store {store} - {res.status_code}")
    except:
        print("Request failed")
    time.sleep(0.1) # Fast sales