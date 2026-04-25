CREATE TABLE public.teste (
  id SERIAL PRIMARY KEY,
  name VARCHAR(100),
  year DATE
);

INSERT INTO public.teste (name, year)
SELECT
  md5(random()::text),
  DATE '2000-01-01' + (random() * 8000)::int
FROM generate_series(1, 4000);

INSERT INTO public.teste (name, year) VALUES ('João Silva', '2024-01-15');
INSERT INTO public.teste (name, year) VALUES ('Maria Santos', '2023-06-20');
INSERT INTO public.teste (name, year) VALUES ('Pedro Costa', '2022-11-30');

UPDATE public.teste SET name = 'João Atualizado' WHERE id = 4001;

DELETE FROM public.teste WHERE id = 4002;