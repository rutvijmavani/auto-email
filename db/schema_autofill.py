"""db/schema_autofill.py — the tables of the autofill question matching design.

One job: create those tables. init_db() calls create_autofill_tables(c) once.
Columns are those of docs/autofill-question-matching-design.md, section 11 (tables 1-7) and
section 14.4 (the decision log) and 11.8 (the application log).

pgvector is installed on the server in its own step (14.8, step 3). A server without it must
still deploy, so the embedding column is added only when the extension can be used and
AUTOFILL_EMBEDDING_DIM says how long a vector is (add_embedding_column).
"""

from config import AUTOFILL_EMBEDDING_DIM
from db.autofill_seed import seed_wordings
from logger import get_logger

logger = get_logger(__name__)


def _create_wording_tables(c):
    # 11.2 Wording: shared by all users, holds no answers. root_id names the meaning.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_wording (
            wording_id      BIGSERIAL PRIMARY KEY,
            text            TEXT   NOT NULL UNIQUE,
            root_id         TEXT   NOT NULL,
            changed_version BIGINT NOT NULL DEFAULT 0,
            suspended       BOOLEAN NOT NULL DEFAULT FALSE
        )
    """)
    # 4.3: a wording's link to its root is stopped here until the admin decides. Tables made before
    # this column existed get it now.
    c.execute("ALTER TABLE autofill_wording ADD COLUMN IF NOT EXISTS suspended BOOLEAN NOT NULL DEFAULT FALSE")
    c.execute("CREATE INDEX IF NOT EXISTS idx_autofill_wording_root ON autofill_wording(root_id)")
    c.execute("CREATE INDEX IF NOT EXISTS idx_autofill_wording_changed ON autofill_wording(changed_version)")

    # The latest shared mapping version (11.2): one row, one number.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_mapping_version (
            id      SMALLINT PRIMARY KEY CHECK (id = 1),
            version BIGINT NOT NULL DEFAULT 0
        )
    """)
    c.execute("INSERT INTO autofill_mapping_version (id, version) VALUES (1, 0) ON CONFLICT DO NOTHING")

    # 11.3 Link: two questions judged the same.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_link (
            new_wording_id   BIGINT NOT NULL REFERENCES autofill_wording(wording_id) ON DELETE CASCADE,
            saved_wording_id BIGINT NOT NULL REFERENCES autofill_wording(wording_id) ON DELETE CASCADE,
            status           TEXT   NOT NULL DEFAULT 'in use' CHECK (status IN ('in use', 'suspended')),
            PRIMARY KEY (new_wording_id, saved_wording_id)
        )
    """)
    c.execute("CREATE INDEX IF NOT EXISTS idx_autofill_link_saved ON autofill_link(saved_wording_id)")
    seed_wordings(c)   # 4.1: the basic profile roots start with a few wordings each


def _create_training_table(c):
    # 11.1 Training: Quora's decision and Gemma's and the admin's labels for one pair.
    # `picked` is not in 11.1: the prototype records which saved question a fill chose.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_training (
            new_wording_id    BIGINT NOT NULL REFERENCES autofill_wording(wording_id) ON DELETE CASCADE,
            saved_wording_id  BIGINT NOT NULL REFERENCES autofill_wording(wording_id) ON DELETE CASCADE,
            quora_verdict     TEXT,
            score_new_first   REAL,
            score_saved_first REAL,
            quora_model       TEXT,
            picked            BOOLEAN NOT NULL DEFAULT FALSE,
            gemma_label       TEXT,
            admin_label       TEXT,
            learned           TEXT,
            created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (new_wording_id, saved_wording_id)
        )
    """)
    c.execute("CREATE INDEX IF NOT EXISTS idx_autofill_training_saved ON autofill_training(saved_wording_id)")


def _create_profile_table(c):
    # 11.4 User answers: one JSONB profile per user. Login email and password never go here.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_profile (
            user_id INTEGER PRIMARY KEY REFERENCES users(id),
            profile JSONB   NOT NULL DEFAULT '{}'::jsonb,
            version BIGINT  NOT NULL DEFAULT 0
        )
    """)


def _create_resume_table(c):
    # One resume file per user (profile page); the extension reads it to fill the upload box.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_resume (
            user_id      INTEGER PRIMARY KEY REFERENCES users(id),
            filename     TEXT        NOT NULL,
            content_type TEXT        NOT NULL,
            size_bytes   INTEGER     NOT NULL,
            data         BYTEA       NOT NULL,
            uploaded_at  TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)


def _create_check_tables(c):
    # 11.5 Check run: one row per night.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_check_run (
            run_id                BIGSERIAL PRIMARY KEY,
            run_date              TIMESTAMPTZ NOT NULL DEFAULT now(),
            old_model             TEXT,
            new_model             TEXT,
            pairs_tested          INTEGER,
            wrong_fills_old       INTEGER,
            wrong_fills_new       INTEGER,
            misses_old            INTEGER,
            misses_new            INTEGER,
            same_score_change     REAL,
            different_score_change REAL,
            decision              TEXT CHECK (decision IN ('went live', 'rolled back')),
            reason                TEXT
        )
    """)
    # 11.6 Check result: one row per pair tested in one run.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_check_result (
            run_id         BIGINT NOT NULL REFERENCES autofill_check_run(run_id) ON DELETE CASCADE,
            wording_id_1   BIGINT NOT NULL REFERENCES autofill_wording(wording_id) ON DELETE CASCADE,
            wording_id_2   BIGINT NOT NULL REFERENCES autofill_wording(wording_id) ON DELETE CASCADE,
            graph_relation TEXT,
            old_verdict    TEXT,
            new_verdict    TEXT,
            gemma_label    TEXT,
            PRIMARY KEY (run_id, wording_id_1, wording_id_2)
        )
    """)


def _create_monitor_table(c):
    # 11.7 Wording monitor: fills and changes per user per question.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_wording_monitor (
            user_id     INTEGER NOT NULL REFERENCES users(id),
            wording_id  BIGINT  NOT NULL REFERENCES autofill_wording(wording_id) ON DELETE CASCADE,
            appearances INTEGER NOT NULL DEFAULT 0,
            changes     INTEGER NOT NULL DEFAULT 0,
            last_from   TEXT,
            last_to     TEXT,
            last_method TEXT,
            PRIMARY KEY (user_id, wording_id)
        )
    """)
    c.execute("CREATE INDEX IF NOT EXISTS idx_autofill_monitor_wording ON autofill_wording_monitor(wording_id)")


def _create_decision_tables(c):
    # 14.4 Table A: who decided the company and the title, one row per application.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_decision (
            application_id     BIGINT PRIMARY KEY REFERENCES applications(id) ON DELETE CASCADE,
            company_guess      TEXT,
            company_final      TEXT,
            company_changed    BOOLEAN,
            company_decided_by TEXT CHECK (company_decided_by IN ('rules', 'model', 'model_top', 'none')),
            title_guess        TEXT,
            title_final        TEXT,
            title_changed      BOOLEAN,
            title_source       TEXT,
            model_version      TEXT,
            created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
        )
    """)
    # 14.4 Table B: every candidate name with its counts.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_decision_candidate (
            id             BIGSERIAL PRIMARY KEY,
            application_id BIGINT NOT NULL REFERENCES applications(id) ON DELETE CASCADE,
            field          TEXT   NOT NULL CHECK (field IN ('company', 'title')),
            name           TEXT   NOT NULL,
            from_rule      TEXT,
            rule_count     INTEGER,
            model_count    INTEGER,
            model_score    REAL,
            was_picked     BOOLEAN NOT NULL DEFAULT FALSE
        )
    """)
    c.execute("CREATE INDEX IF NOT EXISTS idx_autofill_candidate_app ON autofill_decision_candidate(application_id)")


def _create_fill_log_table(c):
    # 11.8 Application log: one row per Fill click of a submitted application. Numbers only, no answers.
    # fill_id is made by the extension; with user_id it makes a repeated send harmless.
    c.execute("""
        CREATE TABLE IF NOT EXISTS autofill_fill_log (
            user_id            INTEGER     NOT NULL REFERENCES users(id),
            fill_id            TEXT        NOT NULL,
            created_at         TIMESTAMPTZ NOT NULL,
            fill_ms            INTEGER     NOT NULL CHECK (fill_ms >= 0),
            server_ms          INTEGER     NOT NULL CHECK (server_ms >= 0),
            total_questions    INTEGER     NOT NULL CHECK (total_questions >= 0),
            required_questions INTEGER     NOT NULL CHECK (required_questions >= 0),
            filled             INTEGER     NOT NULL CHECK (filled >= 0),
            filled_required    INTEGER     NOT NULL CHECK (filled_required >= 0),
            changed            INTEGER     NOT NULL CHECK (changed >= 0),
            left_blank         INTEGER     NOT NULL CHECK (left_blank >= 0),
            PRIMARY KEY (user_id, fill_id)
        )
    """)
    c.execute("CREATE INDEX IF NOT EXISTS idx_autofill_fill_log_user_time ON autofill_fill_log(user_id, created_at)")


def _pgvector_available(c):
    c.execute("SELECT 1 FROM pg_available_extensions WHERE name = 'vector'")
    return c.fetchone() is not None


def add_embedding_column(c, dim):
    """Add the embedding column and its HNSW index (cosine). Safe to run again.
    Returns False, and changes nothing, when pgvector is not installed on this server."""
    if not _pgvector_available(c):
        return False
    c.execute("CREATE EXTENSION IF NOT EXISTS vector")
    c.execute(f"ALTER TABLE autofill_wording ADD COLUMN IF NOT EXISTS embedding vector({int(dim)})")
    c.execute("CREATE INDEX IF NOT EXISTS idx_autofill_wording_embedding "
              "ON autofill_wording USING hnsw (embedding vector_cosine_ops)")
    return True


def create_autofill_tables(c):
    """Create every autofill table (idempotent). `c` is the cursor init_db() is using."""
    _create_wording_tables(c)
    _create_training_table(c)
    _create_profile_table(c)
    _create_resume_table(c)
    _create_check_tables(c)
    _create_monitor_table(c)
    _create_decision_tables(c)
    _create_fill_log_table(c)
    if AUTOFILL_EMBEDDING_DIM and not add_embedding_column(c, AUTOFILL_EMBEDDING_DIM):
        logger.warning("pgvector is not installed: autofill_wording has no embedding column yet")
