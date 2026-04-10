-- source_db/init.sql

-- Criar a tabela de dados eólicos
CREATE TABLE IF NOT EXISTS wind_data (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMP NOT NULL,
    wind_speed FLOAT,
    power FLOAT,
    ambient_temperature FLOAT
);

-- Criar índice para consultas por data
CREATE INDEX idx_wind_data_timestamp ON wind_data(timestamp);

-- Garantir permissões
GRANT ALL PRIVILEGES ON TABLE wind_data TO postgres;
GRANT USAGE, SELECT ON SEQUENCE wind_data_id_seq TO postgres;