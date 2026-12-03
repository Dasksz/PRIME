CREATE OR REPLACE FUNCTION public.commit_metas_upload(p_upload_id uuid, p_counts jsonb)
 RETURNS void
 LANGUAGE plpgsql
 SET search_path TO ''
 SET statement_timeout TO '55s'
AS $function$
declare t text; n bigint; cols text;
 first_departure date; last_departure date; month_start timestamptz; month_end timestamptz;
begin
 if auth.uid() is null or not public.is_admin() then raise exception 'Apenas administradores'; end if;
 perform pg_advisory_xact_lock(721905);
 for t in select jsonb_object_keys(p_counts) loop
  if t not in ('data_detailed','data_history','data_clients','data_orders','data_stock','data_metadata') then raise exception 'Tabela inválida'; end if;
  select coalesce(sum(jsonb_array_length(rows_data)),0) into n from public.metas_upload_chunks where owner_id=auth.uid() and upload_id=p_upload_id and table_name=t;
  if n<>(p_counts->>t)::bigint or n=0 then raise exception 'Envio incompleto: %',t; end if;
 end loop;
 if not (p_counts ?& array['data_detailed','data_history','data_clients','data_metadata']) then raise exception 'Arquivos obrigatórios ausentes'; end if;
 select min(s.dtsaida at time zone 'UTC')::date, max(s.dtsaida at time zone 'UTC')::date
 into first_departure, last_departure
 from public.metas_upload_chunks c
 cross join lateral jsonb_to_recordset(c.rows_data) s(dtsaida timestamptz)
 where c.owner_id=auth.uid() and c.upload_id=p_upload_id and c.table_name='data_detailed';

 if first_departure is null then
  raise exception 'A planilha do mês atual precisa ter pelo menos uma data de saída válida.';
 end if;
 month_start := date_trunc('month', first_departure::timestamp) at time zone 'UTC';
 month_end := (date_trunc('month', first_departure::timestamp) + interval '1 month') at time zone 'UTC';
 if last_departure >= (month_end at time zone 'UTC')::date then
  raise exception 'A planilha do mês atual contém datas de saída de mais de um mês.';
 end if;

 if exists (
  select 1
  from public.metas_upload_chunks c
  cross join lateral jsonb_to_recordset(c.rows_data) h(dtped timestamptz, dtsaida timestamptz)
  where c.owner_id=auth.uid() and c.upload_id=p_upload_id and c.table_name='data_history'
    and ((h.dtped >= month_start and h.dtped < month_end)
      or (h.dtsaida >= month_start and h.dtsaida < month_end))
 ) then
  raise exception 'Histórico contém pedidos ou saídas de % (mês atual). Retire essas linhas e envie novamente.', to_char(month_start at time zone 'UTC', 'MM/YYYY');
 end if;
 for t in select jsonb_object_keys(p_counts) loop
  select string_agg(format('%I',column_name),',' order by ordinal_position) into cols from information_schema.columns where table_schema='public' and table_name=t and column_name<>'id';
  if t='data_metadata' then
   delete from public.data_metadata where key<>'groq_api_key';
  else execute format('delete from public.%I where id is not null',t);
  end if;
  execute format('insert into public.%I (%s) select %s from public.metas_upload_chunks c cross join lateral jsonb_populate_recordset(null::public.%I,c.rows_data) r where c.owner_id=auth.uid() and c.upload_id=$1 and c.table_name=$2',t,cols,cols,t) using p_upload_id,t;
 end loop;
 delete from public.metas_upload_chunks where owner_id=auth.uid() and (upload_id=p_upload_id or created_at<now()-interval '1 day');
end $function$
