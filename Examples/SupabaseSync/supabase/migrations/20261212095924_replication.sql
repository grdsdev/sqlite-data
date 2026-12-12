create schema replication_private;
revoke all on schema replication_private from public, anon, authenticated;

create table public.items (
  owner_id uuid not null,
  id uuid not null,
  title text not null,
  quantity bigint not null,
  note text,
  primary key (owner_id, id)
);
alter table public.items enable row level security;
revoke all on public.items from public, anon, authenticated;
grant select on public.items to authenticated;
grant select, insert, update, delete on public.items to service_role;
create policy items_read on public.items for select to authenticated
  using (owner_id = (select auth.uid()));

create table replication_private.feed (
  revision bigint generated always as identity primary key,
  owner_id uuid not null,
  row_data jsonb not null
);
create index on replication_private.feed (owner_id, revision);
create table replication_private.receipts (
  owner_id uuid not null,
  id uuid not null,
  mutation jsonb not null,
  primary key (owner_id, id)
);
alter table replication_private.feed enable row level security;
alter table replication_private.receipts enable row level security;

-- The feed sequence is allocated only while this lock is held until commit.
create function replication_private.lock_feed() returns trigger
language plpgsql set search_path = '' as $$
begin
  perform pg_catalog.pg_advisory_xact_lock(714231, 1);
  return null;
end;
$$;
create trigger items_lock_feed before insert or update or delete on public.items
  for each statement execute function replication_private.lock_feed();

create function replication_private.refuse_item_truncate() returns trigger
language plpgsql set search_path = '' as $$
begin
  raise exception 'use DELETE on replicated tables' using errcode = '22023';
end;
$$;
create trigger items_refuse_truncate before truncate on public.items
  for each statement execute function replication_private.refuse_item_truncate();

create function replication_private.capture_item() returns trigger
language plpgsql security definer set search_path = '' as $$
begin
  if tg_op = 'UPDATE' and (old.id, old.owner_id) <> (new.id, new.owner_id) then
    raise exception 'replicated identity and ownership are immutable' using errcode = '22023';
  end if;
  if tg_op = 'DELETE' then
    insert into replication_private.feed (owner_id, row_data)
    values (old.owner_id, jsonb_build_object('table', 'items', 'id', old.id));
  else
    insert into replication_private.feed (owner_id, row_data)
    values (new.owner_id, jsonb_build_object(
      'table', 'items', 'id', new.id, 'values', jsonb_build_object(
        'title', new.title, 'quantity', new.quantity, 'note', new.note
      )
    ));
  end if;
  return null;
end;
$$;
create trigger items_capture after insert or update or delete on public.items
  for each row execute function replication_private.capture_item();

create function replication_private.check_scope(expected_account uuid, schema_version integer)
returns uuid language plpgsql stable set search_path = '' as $$
declare
  account uuid := auth.uid();
begin
  if account is null or account is distinct from expected_account then
    raise exception 'invalid replication account' using errcode = '42501';
  end if;
  if schema_version is distinct from 1 then
    raise exception 'unsupported replication schema' using errcode = '22023';
  end if;
  return account;
end;
$$;

create function replication_private.push(expected_account uuid, schema_version integer, mutations jsonb)
returns jsonb language plpgsql security definer set search_path = '' as $$
declare
  account uuid := replication_private.check_scope(expected_account, schema_version);
  mutation jsonb;
  mutation_id uuid;
  item_id uuid;
  fields jsonb;
  previous jsonb;
  acknowledged uuid[] := '{}';
begin
  if jsonb_typeof(mutations) is distinct from 'array' or jsonb_array_length(mutations) > 100 then
    raise exception 'invalid replication batch' using errcode = '22023';
  end if;
  perform pg_catalog.pg_advisory_xact_lock(714231, 1);
  for mutation in select value from jsonb_array_elements(mutations) loop
    mutation_id := (mutation ->> 'id')::uuid;
    item_id := (mutation #>> '{row,id}')::uuid;
    fields := mutation #> '{row,values}';
    if mutation_id is null or item_id is null
      or (mutation #>> '{row,table}') is distinct from 'items' then
      raise exception 'invalid item mutation' using errcode = '22023';
    end if;

    select receipt.mutation into previous from replication_private.receipts as receipt
    where receipt.owner_id = account and receipt.id = mutation_id;
    if found then
      if previous is distinct from mutation then
        raise exception 'mutation ID already used' using errcode = '22023';
      end if;
    else
      if fields is null or fields = 'null'::jsonb then
        delete from public.items where owner_id = account and id = item_id;
      else
        if jsonb_typeof(fields) is distinct from 'object'
          or not (fields ?& array['title', 'quantity', 'note'])
          or (fields - array['title', 'quantity', 'note']) <> '{}'::jsonb
          or jsonb_typeof(fields -> 'title') <> 'string'
          or jsonb_typeof(fields -> 'quantity') <> 'number'
          or jsonb_typeof(fields -> 'note') not in ('string', 'null') then
          raise exception 'invalid item columns' using errcode = '22023';
        end if;
        insert into public.items (owner_id, id, title, quantity, note)
        values (account, item_id, fields ->> 'title', (fields ->> 'quantity')::bigint, fields ->> 'note')
        on conflict (owner_id, id) do update
        set title = excluded.title, quantity = excluded.quantity, note = excluded.note;
      end if;
      insert into replication_private.receipts (owner_id, id, mutation)
      values (account, mutation_id, mutation);
    end if;
    acknowledged := array_append(acknowledged, mutation_id);
  end loop;
  return to_jsonb(acknowledged);
end;
$$;

create function replication_private.pull(
  expected_account uuid, schema_version integer, after_revision bigint, page_size integer
)
returns jsonb language plpgsql stable security definer set search_path = '' as $$
declare
  account uuid := replication_private.check_scope(expected_account, schema_version);
begin
  if after_revision is null or after_revision < 0 or page_size is null or page_size not between 1 and 100 then
    raise exception 'invalid pull page' using errcode = '22023';
  end if;
  return (
    select coalesce(jsonb_agg(jsonb_build_object('revision', page.revision, 'row', page.row_data)
      order by page.revision), '[]'::jsonb)
    from (
      select revision, row_data from replication_private.feed
      where owner_id = account and revision > after_revision
      order by revision limit page_size
    ) as page
  );
end;
$$;

create function public.sync_push(expected_account uuid, schema_version integer, mutations jsonb)
returns jsonb language sql security invoker set search_path = '' as $$
  select replication_private.push(expected_account, schema_version, mutations);
$$;
create function public.sync_pull(
  expected_account uuid, schema_version integer, after_revision bigint, page_size integer
)
returns jsonb language sql stable security invoker set search_path = '' as $$
  select replication_private.pull(expected_account, schema_version, after_revision, page_size);
$$;

revoke all on all functions in schema replication_private from public, anon, authenticated;
revoke all on function public.sync_push(uuid, integer, jsonb) from public, anon, authenticated;
revoke all on function public.sync_pull(uuid, integer, bigint, integer) from public, anon, authenticated;
grant usage on schema replication_private to authenticated;
grant execute on function replication_private.push(uuid, integer, jsonb) to authenticated;
grant execute on function replication_private.pull(uuid, integer, bigint, integer) to authenticated;
grant execute on function public.sync_push(uuid, integer, jsonb) to authenticated;
grant execute on function public.sync_pull(uuid, integer, bigint, integer) to authenticated;
