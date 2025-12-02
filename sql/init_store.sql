CREATE TABLE IF NOT EXISTS store_ingredients (
    id SERIAL PRIMARY KEY,
    ingredient_name TEXT UNIQUE NOT NULL,
    current_quantity INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS store_orders (
    id SERIAL PRIMARY KEY,
    store_id INTEGER,
    order_details JSONB,
    status TEXT,
    created_at TIMESTAMP DEFAULT NOW()
);

-- Seed some initial data for Store 1
INSERT INTO store_ingredients (ingredient_name, current_quantity) VALUES 
('Burger Patty', 50), ('Buns', 50), ('Lettuce Leaf', 50), 
('Fries', 50), ('Ketchup Packet', 100), ('Chicken Patty', 50), 
('Mayo', 50), ('Spicy Sauce', 50), ('Veg Patty', 50), 
('Tomato Slice', 50), ('Onion Slice', 50), ('Fish Patty', 50), 
('Tartar Sauce', 50), ('Cheese Slice', 50), ('Bacon Strip', 50), 
('BBQ Sauce', 50), ('Mushroom Portion', 50), ('Swiss Cheese Slice', 50), 
('Salad Mix', 50), ('Cucumber Slice', 50), ('Salad Dressing Packet', 50), 
('Grilled Chicken Strips', 50), ('Croutons', 50), ('Parmesan Sprinkle', 50), 
('Caesar Dressing Packet', 50), ('Tortilla Wrap', 50), 
('Onion Rings', 50), ('Nugget Piece', 200)
ON CONFLICT DO NOTHING;