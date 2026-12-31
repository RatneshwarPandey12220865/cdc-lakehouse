-- A change the store's developers might make without telling the data team.
alter table customers add column if not exists loyalty_tier text;
update customers set loyalty_tier = 'gold', updated_at = now() where customer_id % 5 = 0;
