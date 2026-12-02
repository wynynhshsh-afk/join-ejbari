-- یک‌بار در Supabase (SQL Editor) اجرا کنید
-- برای فعال‌شدن «خرید تعرفه‌ی ممبری» در فروش خودکار جوین اجباری

alter table sale_reservations add column if not exists mode text not null default 'hours';
alter table sale_reservations add column if not exists members bigint;
