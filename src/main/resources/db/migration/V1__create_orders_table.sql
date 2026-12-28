CREATE TABLE orders (
                        id BIGSERIAL PRIMARY KEY,
                        customer_id VARCHAR(100) NOT NULL,
                        product_name VARCHAR(255) NOT NULL,
                        quantity INTEGER NOT NULL,
                        status VARCHAR(50) NOT NULL,
                        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);