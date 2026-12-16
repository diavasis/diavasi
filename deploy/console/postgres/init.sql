CREATE SCHEMA IF NOT EXISTS app;

CREATE TABLE app.invoices (
  id bigint PRIMARY KEY,
  total int NOT NULL
);
INSERT INTO app.invoices (id, total)
SELECT g, (g * 10)::int FROM generate_series(1, 2000) AS g;

CREATE TABLE app.orders (
  id bigint PRIMARY KEY,
  customer text NOT NULL,
  total int NOT NULL
);
INSERT INTO app.orders (id, customer, total)
SELECT g, 'acct-' || (g % 40), (g % 1000)::int FROM generate_series(1, 80000) AS g;

CREATE TABLE app.crm (
  id bigint PRIMARY KEY,
  name text NOT NULL
);
INSERT INTO app.crm (id, name)
SELECT g, 'contact-' || g FROM generate_series(1, 4000) AS g;
