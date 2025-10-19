-- Clinical Data ETL Pipeline Database Schema
-- TODO: Candidate to design and implement optimal schema

-- Basic schema provided for bootstrapping
-- Candidate should enhance with proper indexes, constraints, and optimization

-- ETL Jobs tracking table
CREATE TABLE IF NOT EXISTS etl_jobs (
    id UUID PRIMARY KEY,
    filename VARCHAR(255) NOT NULL,
    study_id VARCHAR(50),
    status VARCHAR(20) NOT NULL DEFAULT 'pending',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS studies(
    study_id VARCHAR(50) PRIMARY KEY,
    title TEXT
);

CREATE TABLE IF NOT EXISTS sites (
    site_id VARCHAR(50) PRIMARY KEY,
    name TEXT
);

-- Junction table for valid (study, site) pairs
CREATE TABLE IF NOT EXISTS study_site (
    study_id VARCHAR(50) NOT NULL,
    site_id VARCHAR(50) NOT NULL,
    PRIMARY KEY (study_id, site_id),
    FOREIGN KEY (study_id) REFERENCES studies(study_id),
    FOREIGN KEY (site_id) REFERENCES sites(site_id)
);

CREATE TABLE IF NOT EXISTS participants (
    participant_id VARCHAR(50) PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS measurement_types (
    measurement_type VARCHAR(50) PRIMARY KEY,
    unit VARCHAR(20) NOT NULL
);

-- Processed (normalized) measurements: one row per measurement event
CREATE TABLE IF NOT EXISTS processed_measurements (
    measurement_id BIGSERIAL PRIMARY KEY,
    study_id VARCHAR(50) NOT NULL,
    participant_id VARCHAR(50) NOT NULL,
    measurement_type VARCHAR(50) NOT NULL,
    measured_at TIMESTAMP WITH TIME ZONE NOT NULL,
    site_id VARCHAR(50) NOT NULL,
    quality_score DECIMAL(3,2),

    -- Uniqueness for surrogate key and composite key
    UNIQUE (study_id, participant_id, measurement_type, measured_at),

    -- Entity relationships
    FOREIGN KEY (study_id) REFERENCES studies(study_id),
    FOREIGN KEY (participant_id) REFERENCES participants(participant_id),
    FOREIGN KEY (measurement_type) REFERENCES measurement_types(measurement_type),
    FOREIGN KEY (site_id) REFERENCES sites(site_id),

    -- Validate that (study_id, site_id) is an allowed pairing
    FOREIGN KEY (study_id, site_id) REFERENCES study_site(study_id, site_id)
);

CREATE TABLE IF NOT EXISTS processed_measurement_values (
    measurement_id BIGINT NOT NULL REFERENCES processed_measurements(measurement_id) ON DELETE CASCADE,
    component VARCHAR(30) NOT NULL, -- 'scalar' | 'systolic' | 'diastolic', etc.
    value DOUBLE PRECISION NOT NULL,
    unit VARCHAR(20),
    PRIMARY KEY (measurement_id, component)
);

-- Sample basic table structure (candidate should enhance)
CREATE TABLE IF NOT EXISTS clinical_measurements (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    study_id VARCHAR(50) NOT NULL,
    participant_id VARCHAR(50) NOT NULL,
    measurement_type VARCHAR(50) NOT NULL,
    value TEXT NOT NULL,
    unit VARCHAR(20),
    timestamp TIMESTAMP NOT NULL,
    site_id VARCHAR(50) NOT NULL,
    quality_score DECIMAL(3,2),
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Basic indexes (candidate should optimize)
CREATE INDEX IF NOT EXISTS idx_clinical_measurements_study_id ON clinical_measurements(study_id);
CREATE INDEX IF NOT EXISTS idx_clinical_measurements_participant_id ON clinical_measurements(participant_id);
CREATE INDEX IF NOT EXISTS idx_clinical_measurements_timestamp ON clinical_measurements(timestamp);

-- ETL Jobs indexes
CREATE INDEX IF NOT EXISTS idx_etl_jobs_status ON etl_jobs(status);
CREATE INDEX IF NOT EXISTS idx_etl_jobs_created_at ON etl_jobs(created_at);

--For participant’s history
CREATE INDEX IF NOT EXISTS idx_pm_part_time
  ON processed_measurements (participant_id, measured_at DESC);
CREATE INDEX IF NOT EXISTS idx_pm_part_type_time
  ON processed_measurements (participant_id, measurement_type, measured_at DESC);
-- If often filter by study & time (dashboards, cohorts)
CREATE INDEX IF NOT EXISTS idx_pm_study_time
  ON processed_measurements (study_id, measured_at DESC);
-- If site filtering is common
CREATE INDEX IF NOT EXISTS idx_pm_site
  ON processed_measurements (site_id);

-- PK(measurement_id, component) already indexes measurement_id.
-- To query things like “all systolic values” across many measurements:
CREATE INDEX IF NOT EXISTS idx_pmv_component
  ON processed_measurement_values (component);
CREATE INDEX IF NOT EXISTS idx_pmv_value 
  ON processed_measurement_values (value);