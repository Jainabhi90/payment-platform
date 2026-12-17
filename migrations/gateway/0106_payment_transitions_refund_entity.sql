-- A-V1-M1A (Abhi range 0100-0199): Allow 'refund' entity_type in payment_transitions.

set role app_owner;

alter table app.payment_transitions
  drop constraint if exists payment_transitions_entity_check;

alter table app.payment_transitions
  add constraint payment_transitions_entity_check
    check (entity_type in ('order', 'intent', 'attempt', 'refund'));

reset role;
