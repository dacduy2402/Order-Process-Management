-- Create databases for each microservice
CREATE DATABASE auth_db;
CREATE DATABASE product_db;
CREATE DATABASE order_db;
CREATE DATABASE inventory_db;
CREATE DATABASE invoice_db;

-- Grant privileges (dogoo user already exists from POSTGRES_USER env)
GRANT ALL PRIVILEGES ON DATABASE auth_db TO dogoo;
GRANT ALL PRIVILEGES ON DATABASE product_db TO dogoo;
GRANT ALL PRIVILEGES ON DATABASE order_db TO dogoo;
GRANT ALL PRIVILEGES ON DATABASE inventory_db TO dogoo;
GRANT ALL PRIVILEGES ON DATABASE invoice_db TO dogoo;
