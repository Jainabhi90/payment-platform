-- A-M5 (Abhi range 0100-0199): Collection hold persistence on payment_intents.

set role app_owner;

alter table app.payment_intents
  add column collection_held boolean not null default false;

reset role;
