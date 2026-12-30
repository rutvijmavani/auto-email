"""Tables and columns for sign-in: a role and a password hash on users, one row per sign-in, one row per wrong password."""

ROLES = ("user", "admin")


def create_auth_tables(c):
    """Idempotent. `c` is the cursor/connection init_db uses."""
    roles = ", ".join("'%s'" % r for r in ROLES)
    c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS role TEXT NOT NULL DEFAULT 'user'")
    c.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS password_hash TEXT")
    c.execute("ALTER TABLE users DROP CONSTRAINT IF EXISTS users_role_check")
    c.execute("ALTER TABLE users ADD CONSTRAINT users_role_check CHECK (role IN (%s))" % roles)

    # One email is one account whatever its case. If old rows already collide, the index is skipped
    # (with a notice) until someone merges them; sign-up and add_user.py still refuse a second one.
    c.execute("""
        DO $$ BEGIN
            CREATE UNIQUE INDEX IF NOT EXISTS users_email_lower_key ON users (lower(email));
        EXCEPTION WHEN unique_violation THEN
            RAISE NOTICE 'users_email_lower_key not created: two users share an email apart from case';
        END $$""")

    # Only a hash of the token is stored, so a leaked table cannot be used to sign in.
    c.execute("""
        CREATE TABLE IF NOT EXISTS auth_session (
            token_hash   TEXT PRIMARY KEY,
            user_id      INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            expires_at   TIMESTAMPTZ NOT NULL
        )""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_auth_session_user ON auth_session (user_id)")

    c.execute("""
        CREATE TABLE IF NOT EXISTS auth_failed_signin (
            id         BIGSERIAL PRIMARY KEY,
            email      TEXT NOT NULL,
            failed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_auth_failed_email ON auth_failed_signin (email, failed_at)")

    # One row per sign-up that passed the input checks: sign-up hashes a password (costly), so it is capped.
    c.execute("""
        CREATE TABLE IF NOT EXISTS auth_signup_attempt (
            id          BIGSERIAL PRIMARY KEY,
            attempted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )""")
    c.execute("CREATE INDEX IF NOT EXISTS idx_auth_signup_attempted ON auth_signup_attempt (attempted_at)")
