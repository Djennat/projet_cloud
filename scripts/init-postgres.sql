-- Création de la table de destination
CREATE TABLE IF NOT EXISTS cleaned_data (
    id SERIAL PRIMARY KEY,
    date DATE,
    category VARCHAR(100),
    value NUMERIC(15,2),
    normalized_value NUMERIC(10,5),
    region VARCHAR(50),
    is_outlier BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index pour optimiser les requêtes
CREATE INDEX idx_date ON cleaned_data(date);
CREATE INDEX idx_category ON cleaned_data(category);
CREATE INDEX idx_region ON cleaned_data(region);