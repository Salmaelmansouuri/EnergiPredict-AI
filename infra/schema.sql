CREATE TABLE IF NOT EXISTS readings (
 event_id text PRIMARY KEY, meter_id text NOT NULL, event_ts text NOT NULL, kw double precision NOT NULL, dataset text NOT NULL
);
CREATE PUBLICATION energy_pub FOR TABLE readings;
CREATE TABLE IF NOT EXISTS live_readings (
 event_id text PRIMARY KEY, meter_id text NOT NULL, event_ts timestamp NOT NULL, kw double precision NOT NULL,
 received_at timestamptz NOT NULL DEFAULT now(), dataset text NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_metrics (
 observed_at timestamptz NOT NULL DEFAULT now(), batch_id bigint UNIQUE, received bigint, accepted bigint, rejected bigint, lag_seconds double precision
);
CREATE TABLE IF NOT EXISTS gold_hourly (hour_ts timestamp, meter_id text, energy_kwh double precision, peak_kw double precision, readings bigint, dataset text);
CREATE TABLE IF NOT EXISTS gold_cube (day date, meter_id text, energy_kwh double precision, peak_kw double precision, readings bigint, dataset text);
CREATE TABLE IF NOT EXISTS forecasts (target_hour timestamp, predicted_kwh double precision, model text, dataset text);
CREATE TABLE IF NOT EXISTS model_metrics (model text, mae double precision, rmse double precision, r2 double precision, split_ts timestamp, test_rows bigint, dataset text);
CREATE TABLE IF NOT EXISTS catalog (name text PRIMARY KEY, layer text, grain text, owner_name text, description text, upstream text, sensitivity text);
INSERT INTO catalog VALUES
 ('bronze_batch','Bronze','source row','Malak','Historique brut + provenance','CSV','pseudonymized'),
 ('bronze_stream','Bronze','Kafka offset','Malak','Enveloppes CDC originales','PostgreSQL / Kafka','pseudonymized'),
 ('silver','Silver','dataset / meter / quarter-hour','Malak','Mesures conformes, dédupliquées','Bronze / GE','pseudonymized'),
 ('gold_hourly','Gold','meter / hour','Salma','Énergie et puissance maximale','Silver','pseudonymized'),
 ('gold_cube','Gold','meter / day (cube SQL rollups)','Salma','Agrégats métier','Silver','pseudonymized'),
 ('forecasts','Gold','target hour','Salma','Prévision agrégée à H+1','Gold / MLlib','aggregate'),
 ('pipeline_metrics','Serving','microbatch','Youssef','Qualité et latence technique','Streaming','technical')
 ON CONFLICT(name) DO NOTHING;
CREATE ROLE energy_reader LOGIN PASSWORD :'reader_password';
GRANT CONNECT ON DATABASE energy TO energy_reader;
GRANT USAGE ON SCHEMA public TO energy_reader;
GRANT SELECT ON live_readings,pipeline_metrics,gold_hourly,gold_cube,forecasts,model_metrics,catalog TO energy_reader;
