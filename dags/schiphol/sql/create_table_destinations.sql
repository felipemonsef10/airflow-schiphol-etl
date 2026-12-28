CREATE TABLE IF NOT EXISTS destinations (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    city TEXT,
    country TEXT,
    iata VARCHAR(8),
    CHECK (
        iata = UPPER(iata)
    )
);