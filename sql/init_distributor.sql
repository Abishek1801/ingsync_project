CREATE TABLE IF NOT EXISTS distributor_inventory (
    id SERIAL PRIMARY KEY,
    ingredient_name TEXT UNIQUE NOT NULL,
    available_stock INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS global_analytics (
    id SERIAL PRIMARY KEY,
    store_id INTEGER,
    ingredient_name TEXT,
    total_sold INTEGER DEFAULT 0,
    last_updated TIMESTAMP DEFAULT NOW(),
    UNIQUE (store_id, ingredient_name)
);

    

-- Seed huge stock for Distributor
INSERT INTO distributor_inventory (ingredient_name, available_stock) VALUES 
    ('Burger Patty', 3500),
    ('Buns', 3500),
    ('Lettuce Leaf', 2500),
    ('Fries', 8000),
    ('Ketchup Packet', 12000),
    ('Chicken Patty', 2800),
    ('Mayo', 4000),
    ('Spicy Sauce', 2500),
    ('Veg Patty', 1800),
    ('Tomato Slice', 5000),
    ('Onion Slice', 4200),
    ('Fish Patty', 1600),
    ('Tartar Sauce', 1800),
    ('Cheese Slice', 5200),
    ('Bacon Strip', 3000),
    ('BBQ Sauce', 2200),
    ('Mushroom Portion', 1500),
    ('Swiss Cheese Slice', 2000),
    ('Salad Mix', 2600),
    ('Cucumber Slice', 3800),
    ('Salad Dressing Packet', 4500),
    ('Grilled Chicken Strips', 2400),
    ('Croutons', 2100),
    ('Parmesan Sprinkle', 1900),
    ('Caesar Dressing Packet', 3200),
    ('Tortilla Wrap', 2800),
    ('Onion Rings', 4000),
    ('Nugget Piece', 9000)
ON CONFLICT DO NOTHING;