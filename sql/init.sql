-- The online store's own database. Nothing here knows about the lakehouse.
create table customers (
    customer_id bigint generated always as identity primary key,
    name        text        not null,
    email       text        not null,
    city        text        not null,
    segment     text        not null check (segment in ('consumer', 'business')),
    updated_at  timestamptz not null default now()
);

create table products (
    product_id bigint generated always as identity primary key,
    name       text           not null,
    category   text           not null,
    price      numeric(10, 2) not null check (price >= 0),
    updated_at timestamptz    not null default now()
);

create table orders (
    order_id    bigint generated always as identity primary key,
    -- No foreign key: the store may delete a customer and keep the order.
    customer_id bigint         not null,
    product_id  bigint         not null references products,
    quantity    int            not null check (quantity > 0),
    unit_price  numeric(10, 2) not null,
    status      text           not null check (status in ('placed', 'shipped', 'cancelled')),
    ordered_at  timestamptz    not null default now(),
    updated_at  timestamptz    not null default now()
);

create publication lakehouse for table customers, products, orders;
