-- Runs once, the first time the warehouse volume is created.
-- Bronze is loaded by Python; dbt creates the silver and gold schemas itself.
create schema if not exists bronze;
