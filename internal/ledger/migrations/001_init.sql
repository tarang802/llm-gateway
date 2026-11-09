create table tenants (
    id               text primary key,
    api_key_hash     bytea not null unique,
    budget_micro_usd bigint not null check (budget_micro_usd >= 0),
    rpm_limit        int not null check (rpm_limit > 0)
);

create table ledger (
    request_id         uuid primary key,
    tenant_id          text not null references tenants (id),
    idempotency_key    text,
    reserved_micro_usd bigint not null check (reserved_micro_usd >= 0),
    settled_micro_usd  bigint check (settled_micro_usd >= 0),
    status             text not null check (status in ('reserved', 'settled', 'released', 'expired')),
    provider           text,
    created_at         timestamptz not null default now(),
    expires_at         timestamptz not null,
    settled_at         timestamptz,
    constraint ledger_idempotency unique (tenant_id, idempotency_key)
);

create index ledger_reserved_expiry on ledger (status, expires_at) where status = 'reserved';
