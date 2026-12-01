-- ============================================================================
-- CROC GROUP HUB - SUPABASE SCHEMA (OPTIONAL PERSISTENT STORAGE + REALTIME)
-- Copy toàn bộ nội dung file này vào Supabase Dashboard -> SQL Editor -> Run.
-- Nếu chưa chạy file này, Web vẫn tự động hoạt động qua Supabase Realtime
-- (Broadcast + Presence) không cần bảng!
-- ============================================================================

create extension if not exists pgcrypto;

-- 1. Bảng lưu trạng thái phòng & tối đa đúng 2 Slot Relay (relay_a, relay_b)
create table if not exists public.croc_hub_rooms (
    room_id text primary key,
    relay_pass text not null default 'croc-hub-pass',
    shared_code text not null default '',
    relay_a jsonb not null default '{"active": false}'::jsonb,
    relay_b jsonb not null default '{"active": false}'::jsonb,
    updated_by text not null default '',
    updated_at timestamptz not null default now(),
    constraint croc_hub_relay_a_is_object check (jsonb_typeof(relay_a) = 'object'),
    constraint croc_hub_relay_b_is_object check (jsonb_typeof(relay_b) = 'object')
);

-- 2. Bảng lưu lịch sử chat nhóm, thẻ chia sẻ kết nối, thẻ phiên truyền 1->N & resume
create table if not exists public.croc_hub_messages (
    id uuid primary key default gen_random_uuid(),
    room_id text not null,
    sender_id text not null,
    sender_name text not null,
    kind text not null default 'chat', -- 'chat' | 'relay_share' | 'transfer_offer' | 'resume_request' | 'transfer_status' | 'system'
    content text not null default '',
    payload jsonb not null default '{}'::jsonb,
    created_at timestamptz not null default now()
);

create index if not exists idx_croc_hub_messages_room_created
    on public.croc_hub_messages (room_id, created_at desc);

-- 3. Bật Row Level Security (RLS) cho phép thành viên dùng Anon Key đồng bộ theo phòng
alter table public.croc_hub_rooms enable row level security;
alter table public.croc_hub_messages enable row level security;

drop policy if exists "croc_hub_rooms_anon_all" on public.croc_hub_rooms;
create policy "croc_hub_rooms_anon_all"
    on public.croc_hub_rooms
    for all
    to anon, authenticated
    using (true)
    with check (true);

drop policy if exists "croc_hub_messages_anon_all" on public.croc_hub_messages;
create policy "croc_hub_messages_anon_all"
    on public.croc_hub_messages
    for all
    to anon, authenticated
    using (true)
    with check (true);

-- 4. Bật Supabase Realtime cho 2 bảng (chạy lặp lại an toàn không báo lỗi)
do $$
begin
    if exists (select 1 from pg_publication where pubname = 'supabase_realtime') then
        if not exists (
            select 1 from pg_publication_tables
            where pubname = 'supabase_realtime'
              and schemaname = 'public'
              and tablename = 'croc_hub_rooms'
        ) then
            alter publication supabase_realtime add table public.croc_hub_rooms;
        end if;

        if not exists (
            select 1 from pg_publication_tables
            where pubname = 'supabase_realtime'
              and schemaname = 'public'
              and tablename = 'croc_hub_messages'
        ) then
            alter publication supabase_realtime add table public.croc_hub_messages;
        end if;
    end if;
end $$;
