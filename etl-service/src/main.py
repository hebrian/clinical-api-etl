from fastapi import FastAPI, HTTPException, BackgroundTasks
from pydantic import BaseModel
from typing import Dict, Iterable, Iterator, List, Mapping, Optional, Tuple, Any
import uvicorn
import os
import pandas as pd
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
import csv
import uuid
from fastapi.responses import JSONResponse

try:
    import psycopg2
    from psycopg2.extras import execute_values
except ImportError as exc:
    psycopg2 = None
    print("psycopg2 is not installed. Database operations will not work.")
    execute_values = None


app = FastAPI(title="Clinical Data ETL Service", version="1.0.0")

# In-memory job storage (for demo purposes)
# In production, this would use a proper database or job queue
jobs: Dict[str, Dict[str, Any]] = {}

# Quality validation thresholds
QUALITY_THRESHOLD = float(os.getenv("QUALITY_THRESHOLD", "0.8"))

# Location of data files. In production, this might be an S3 bucket or similar
# For demo, we use a local directory. Default to ./data relative to application root
DATA_DIR = os.getenv("DATA_DIR", "./data")

class ETLJobRequest(BaseModel):
    jobId: Optional[str] = None  # allow client to omit this
    filename: str
    studyId: Optional[str] = None

class ETLJobResponse(BaseModel):
    jobId: str
    status: str
    message: str

class ETLJobStatus(BaseModel):
    jobId: str
    status: str
    progress: Optional[int] = None
    message: Optional[str] = None

@dataclass
class RawMeasurement:
    study_id: str
    participant_id: str
    measurement_type: str
    measured_at: datetime
    site_id: str
    value: Optional[str]
    quality_score: Optional[float]
    unit: Optional[str]

    @classmethod
    def from_dict(cls, row: Mapping[str, str]) -> "RawMeasurement":
        # timestamp -> Python datetime (UTC)
        ts = pd.to_datetime(row.get("timestamp"), utc=True, errors="coerce")
        measured_at = ts.to_pydatetime() if ts is not None and not pd.isna(ts) else None

        # quality_score -> float or None
        qs_raw = row.get("quality_score")
        try:
            quality = float(qs_raw) if qs_raw not in (None, "") else None
        except ValueError:
            quality = None

        return cls(
            study_id=row.get("study_id").strip(),
            participant_id=row.get("participant_id").strip(),
            measurement_type=row.get("measurement_type").strip(),
            measured_at=measured_at,
            site_id=row.get("site_id").strip(),
            value=row.get("value").strip(),
            quality_score=quality,
            unit=(row.get("unit") or None),
        )

@app.get("/health")
async def health_check() -> Dict[str, str]:
    """Health endpoint to verify the ETL service is running."""
    return {"status": "healthy", "service": "etl"}

@app.post("/jobs", response_model=ETLJobResponse)
async def submit_job(job_request: ETLJobRequest, background_tasks: BackgroundTasks) -> ETLJobResponse:
    """
    Submit a new ETL job for processing

    This endpoint accepts a request to process a clinical data file.
    It must include a unique jobId and the filename to process.
    Optionally, a studyId can be provided to associate the data with a specific study.

    The job will be processed asynchronously, and the current status can be checked via the /jobs/{job_id}/status endpoint.
    The actual ETL processing (extraction, transformation, validation, loading) is delegated to background tasks or worker processes.
    """
    #job_id = job_request.jobId
    job_id = str(uuid.uuid4())
    if job_id in jobs:
        raise HTTPException(status_code=400, detail="Job ID already exists")
    
    # Store job in memory (simplified for demo)
    jobs[job_id] = {
        "jobId": job_id,
        "filename": job_request.filename,
        "studyId": job_request.studyId,
        "status": "queued",
        "progress": 0,
        "message": "Job queued",
        # Counts will be updated during processing
        "total_rows": 0,
        "valid_rows": 0,
        "invalid_rows": 0,
    }
    
    # TODO: Implement actual ETL processing
    # This is where the candidate would implement:
    # 1. File extraction
    # 2. Data transformation 
    # 3. Quality validation
    # 4. Database loading
    background_tasks.add_task(process_job, job_id,
                              job_request.filename,
                              job_request.studyId)
    return JSONResponse(
        {
            "jobId": job_id,
            "status": "queued",
            "progress": 0,
            "message": "Job submitted successfully",
            "status_url": f"/jobs/{job_id}/status"
        },
        status_code=202
    )

@app.get("/jobs/{job_id}/status", response_model=ETLJobStatus)
async def get_job_status(job_id: str) -> ETLJobStatus:
    """
    Get the current status of an ETL job
    """
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found")
    
    job = jobs[job_id]
    return ETLJobStatus(
        jobId=job_id,
        status=job["status"],
        progress=job.get("progress"),
        message=job.get("message")
    )

@app.get("/jobs/{job_id}")
async def get_job_details(job_id: str):
    """
    Get detailed information about an ETL job
    """
    if job_id not in jobs:
        raise HTTPException(status_code=404, detail="Job not found")
    
    return jobs[job_id]
 

def update_in_memory_job_status(job_id: str, status: Optional[str] = None, progress: Optional[int] = None, message: Optional[str] = None):
    """Helper function to update job status in memory"""
    if job_id in jobs:
        if status is not None:
            jobs[job_id]["status"] = status
        if progress is not None:
            jobs[job_id]["progress"] = progress
        if message is not None:
            jobs[job_id]["message"] = message

def filter_valid_rows(measurements: List[RawMeasurement]) -> List[RawMeasurement]:
    """Filter and return only valid measurements"""
    valid = []
    for m in measurements:
        # quality check (keep >= threshold; drop if below)
        if m.quality_score is not None:
            try:
                qs = float(m.quality_score)
            except ValueError:
                continue
            if not (0.0 <= qs <= 1.0) or qs < QUALITY_THRESHOLD:
                continue  # drop low-quality

        # parse value
        try:
            _ = parse_value(m.value or "")
        except Exception:
            continue

        # timestamp sanity (it's already a datetime)
        if not isinstance(m.measured_at, datetime):
            continue

        valid.append(m)
    return valid

def parse_csv(file_path: str) -> Iterator[RawMeasurement]:
    """Parse CSV file and return an iterator of RawMeasurement"""
    with open(file_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if not row:
                continue  # Skip empty rows
            measurement = RawMeasurement.from_dict(row)
            if not measurement.participant_id or not measurement.measurement_type:
                continue  # Skip rows missing required fields
            yield measurement

def parse_value(value: str) -> Dict[str, float]:
    """Parse raw value into component values"""
    value = value.strip()
    if "/" in value:
        parts = value.split("/")
        try:
            systolic = float(parts[0])
            diastolic = float(parts[1]) if len(parts) > 1 else None
        except ValueError:
            # Fallback to scalar if parsing fails
            return {"scalar": float(value)}
        result: Dict[str, float] = {}
        result["systolic"] = systolic
        if diastolic is not None:
            result["diastolic"] = diastolic
        return result
    try:
        return {"scalar": float(value)}
    except ValueError:
        raise ValueError(f"Unparseable numeric value: {value}")

@contextmanager
def get_connection() -> Iterator["psycopg2.extensions.connection"]:
    """Yield a PostgreSQL connection using environment variables.

    The following environment variables are read: ``DB_HOST``, ``DB_PORT``,
    ``DB_NAME``, ``DB_USER`` and ``DB_PASSWORD``.  Defaults are provided
    for host (``localhost``) and port (``5432``) to make local development
    convenient.  All other variables are required.

    Importing ``psycopg2`` is deferred until a connection is requested.  If
    the module is unavailable a helpful ``ImportError`` is raised.
    """
    if psycopg2 is None:  # type: ignore
        # Re‑raise the original import error with a friendlier message
        raise ImportError(
            "psycopg2 is required to connect to PostgreSQL. Install it via pip (e.g. `pip install psycopg2-binary`)."
        ) 
    host = os.environ.get("DB_HOST", "localhost")
    port = int(os.environ.get("DB_PORT", "5432"))
    dbname = os.environ.get("DB_NAME")
    user = os.environ.get("DB_USER")
    password = os.environ.get("DB_PASSWORD")
    if not dbname or not user:
        raise RuntimeError(
            "Database name and user must be provided via DB_NAME and DB_USER environment variables"
        )
    conn = psycopg2.connect(host=host, port=port, dbname=dbname, user=user, password=password)  # type: ignore
    try:
        yield conn
    finally:
        conn.close()

def upsert_entities(cur, measurements: List[RawMeasurement]) -> None:
    """Ensure that studies, participants, sites and measurement types exist.

    Uses ``ON CONFLICT DO NOTHING`` so repeated runs are idempotent.  The
    ``measurement_types`` table requires both ``measurement_type`` and
    ``unit``; if a measurement type already exists its unit is not
    overwritten.
    """
    # Collect unique entity identifiers
    studies = {(m.study_id, m.study_id) for m in measurements if m.study_id}
    participants = {(m.participant_id,) for m in measurements if m.participant_id}
    sites = {(m.site_id, m.site_id) for m in measurements if m.site_id}
    # For measurement types we need (type, unit)
    types: List[Tuple[str, Optional[str]]] = []
    for m in measurements:
        if m.measurement_type:
            types.append((m.measurement_type, m.unit))
    # Upsert studies
    if studies:
        execute_values(
            cur,
            "INSERT INTO studies (study_id, title) VALUES %s ON CONFLICT DO NOTHING",
            list(studies),
        )
    # Upsert participants
    if participants:
        execute_values(
            cur,
            "INSERT INTO participants (participant_id) VALUES %s ON CONFLICT DO NOTHING",
            list(participants),
        )
    # Upsert sites
    if sites:
        execute_values(
            cur,
            "INSERT INTO sites (site_id, name) VALUES %s ON CONFLICT DO NOTHING",
            list(sites),
        )
    # Upsert measurement types.  If unit is null we provide a default of 'unknown'.
    unique_types = {(t, u or "unknown") for t, u in types if t}
    if unique_types:
        execute_values(
            cur,
            "INSERT INTO measurement_types (measurement_type, unit) VALUES %s ON CONFLICT DO NOTHING",
            list(unique_types),
        )
    # Upsert study_site pairs
    study_site_pairs = {(m.study_id, m.site_id) for m in measurements if m.study_id and m.site_id}
    if study_site_pairs:
        execute_values(
            cur,
            "INSERT INTO study_site (study_id, site_id) VALUES %s ON CONFLICT DO NOTHING",
            list(study_site_pairs),
        )


def insert_processed_measurements(
    cur,
    measurements: List[RawMeasurement],
    job_id: str,
) -> None:
    """Insert processed measurements and their values in bulk.

    Measurements are normalised into two tables.  A row is inserted into
    ``processed_measurements`` for each unique measurement event (as
    defined by the combination of study, participant, measurement type
    and timestamp).  Then each component of the value is inserted into
    ``processed_measurement_values`` with the corresponding
    ``measurement_id``.

    This function makes use of ``execute_values`` to perform bulk
    inserts efficiently.  If a measurement conflicts with an existing
    row (due to the unique constraint) it is skipped.
    """
    # First insert into processed_measurements and capture the generated ids.
    pm_rows: List[Tuple[str, str, str, datetime, str, Optional[float]]] = []
    for m in measurements:
        measured_at = m.measured_at
        quality = float(m.quality_score) if m.quality_score else None
        pm_rows.append((m.study_id, m.participant_id, m.measurement_type, measured_at, m.site_id, quality))
    # Insert into processed_measurements
    insert_query = (
        "INSERT INTO processed_measurements "
        "(study_id, participant_id, measurement_type, measured_at, site_id, quality_score) "
        "VALUES %s "
        "ON CONFLICT (study_id, participant_id, measurement_type, measured_at) DO NOTHING "
        "RETURNING measurement_id, study_id, participant_id, measurement_type, measured_at"
    )
    measurement_id_map: Dict[Tuple[str, str, str, datetime], int] = {}
    if pm_rows:
        cur.execute("SELECT 1")  # ensure the connection is active
        execute_values(cur, insert_query, pm_rows)
        returned = cur.fetchall() or []
        for row in returned:
            key = (row[1], row[2], row[3], row[4])
            measurement_id_map[key] = row[0]
    # For any rows that were skipped due to conflicts we need to look up
    # their measurement_id.  This ensures idempotency when re‑processing
    # the same data.
    missing_keys = [
        (r.study_id, r.participant_id, r.measurement_type, r.measured_at)
        for r in measurements
        if (r.study_id, r.participant_id, r.measurement_type, r.measured_at)
        not in measurement_id_map
    ]
    if missing_keys:
        lookup_query = (
            "SELECT measurement_id, study_id, participant_id, measurement_type, measured_at "
            "FROM processed_measurements "
            "WHERE (study_id, participant_id, measurement_type, measured_at) IN %s"
        )
        execute_values(cur, lookup_query, missing_keys)
        for row in cur.fetchall():
            key = (row[1], row[2], row[3], row[4])
            measurement_id_map[key] = row[0]
    # Now build rows for processed_measurement_values
    pmv_rows: List[Tuple[int, str, float, str]] = []
    for m in measurements:
        measured_at = m.measured_at
        key = (m.study_id, m.participant_id, m.measurement_type, measured_at)
        measurement_id = measurement_id_map.get(key)
        if measurement_id is None:
            continue
        components = parse_value(m.value)
        for comp, val in components.items():
            pmv_rows.append((measurement_id, comp, val, m.unit or ""))
    if pmv_rows:
        execute_values(
            cur,
            "INSERT INTO processed_measurement_values (measurement_id, component, value, unit) VALUES %s "
            "ON CONFLICT (measurement_id, component) DO UPDATE SET value = EXCLUDED.value, unit = EXCLUDED.unit",
            pmv_rows,
        )


def insert_job_record(
    cur,
    job_id: str,
    filename: str,
    study_id: Optional[str],
    status: str = "processing",
) -> str:
    """Insert a new ETL job record and return the provided job ID.

    The job ID is supplied by the caller (typically originating from the API
    service).  The status is set to ``processing`` by default but can be
    overridden.  This helper does not commit the transaction; the caller
    should commit once all work for the job has completed successfully.
    """
    cur.execute(
        "INSERT INTO etl_jobs (id, filename, study_id, status) VALUES (%s, %s, %s, %s)",
        (job_id, filename, study_id, status),
    )
    return job_id


def update_job_status(cur, job_id: str, status: str, error_message: Optional[str] = None) -> None:
    """Update the status of an ETL job.

    If ``status`` is ``completed`` the ``completed_at`` timestamp is set.
    If ``status`` is ``failed`` the ``error_message`` is recorded.
    """
    if status not in {"completed", "failed"}:
        raise ValueError(f"Invalid job status: {status}")
    if status == "completed":
        cur.execute(
            "UPDATE etl_jobs SET status = %s, updated_at = NOW(), completed_at = NOW() WHERE id = %s",
            (status, job_id),
        )
    else:
        cur.execute(
            "UPDATE etl_jobs SET status = %s, updated_at = NOW(), error_message = %s WHERE id = %s",
            (status, error_message, job_id),
        )

def process_job(job_id: str, filename: str, study_id: Optional[str]) -> None:
    """Background task for processing an ETL job"""
    try:
        update_in_memory_job_status(job_id, "processing", 0, "Starting ETL job")
        file_path = os.path.join(DATA_DIR, filename)
        if not os.path.isfile(file_path):
            update_in_memory_job_status(job_id, status="failed", progress=0, message=f"File not found: {file_path}")
            return
        
        # Step 1: Extract
        update_in_memory_job_status(job_id, status="processing", progress=10, message="Extracting data")
        try:
            raw_measurements = list(parse_csv(file_path))
        except Exception as e:
            update_in_memory_job_status(job_id, status="failed", progress=10, message=f"Error parsing CSV: {e}")
            return
        # Capture total row count for reporting regardless of validity
        total_rows = len(raw_measurements)
        job_rec = jobs.get(job_id)
        if job_rec is not None:
            job_rec["total_rows"] = total_rows
        if not raw_measurements:
            update_in_memory_job_status(job_id, status="failed", progress=20, message="No measurements found in file")
            return
        
        # Step 2: Transform & Validate
        update_in_memory_job_status(job_id, status="processing", progress=20, message="Transforming and validating data")
        valid_measurements = filter_valid_rows(raw_measurements)
        # Update valid/invalid counts on the job record
        job_rec = jobs.get(job_id)
        if job_rec is not None:
            job_rec["valid_rows"] = len(valid_measurements)
            job_rec["invalid_rows"] = total_rows - len(valid_measurements)
        if not valid_measurements:
            update_in_memory_job_status(job_id, status="failed", progress=25, message="No valid measurements after filtering")
            return
        
        # If study_id was provided in the job request, override any study_id in the data
        #******
        effective_study_id = study_id
        unique_studies = {m.study_id for m in valid_measurements if m.study_id}
        if effective_study_id is None and len(unique_studies) == 1:
            effective_study_id = next(iter(unique_studies))

        # Update the job record with the resolved study identifier
        job_rec = jobs.get(job_id)
        if job_rec is not None and effective_study_id:
            job_rec["studyId"] = effective_study_id

        # Step 3: Load
        update_in_memory_job_status(job_id, message="Connecting to database", progress=30)
        
        with get_connection() as conn:
            conn.autocommit = False
            with conn.cursor() as cur:
                # Record job in database
                try:
                    insert_job_record(cur, job_id, filename, effective_study_id, status="processing")
                except Exception as e:
                    conn.rollback()
                    update_in_memory_job_status(job_id, status="failed", progress=30, message=f"Failed to insert job record: {e}")
                    return
                # Upsert reference data
                try:
                    update_in_memory_job_status(job_id, message="Upserting reference entities", progress=40)
                    upsert_entities(cur, valid_measurements)
                except Exception as e:
                    conn.rollback()
                    update_in_memory_job_status(job_id, status="failed", progress=40, message=f"Failed to upsert entities: {e}")
                    return
                # Insert processed measurements
                try:
                    update_in_memory_job_status(job_id, message="Inserting processed measurements", progress=70)
                    insert_processed_measurements(cur, valid_measurements, job_id)
                except Exception as e:
                    conn.rollback()
                    update_in_memory_job_status(job_id, status="failed", progress=70, message=f"Failed to insert measurements: {e}")
                    return
                # Mark job as completed in DB
                try:
                    update_job_status(cur, job_id, "completed")
                except Exception as e:
                    conn.rollback()
                    update_in_memory_job_status(job_id, status="failed", progress=90, message=f"Failed to update job status in DB: {e}")
                    return
                conn.commit()
        update_in_memory_job_status(job_id, status="completed", progress=100, message="ETL job completed successfully")
    except Exception as general_error:
        # Catch any unexpected exceptions
        update_in_memory_job_status(job_id, status="failed", message=f"Unexpected error: {general_error}")
        # optional: log full traceback
        import traceback, sys
        traceback.print_exc(file=sys.stderr)

if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True
    )
