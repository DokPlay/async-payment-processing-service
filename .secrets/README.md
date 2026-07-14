# Public local-demo credentials

These files intentionally contain public test credentials so the Luna Payments MVP can be
started immediately after cloning the repository.

They are safe only for an isolated local demonstration. Before any shared, staging,
Internet-facing, or production deployment, replace every value and use a real secret
manager. The three PostgreSQL secrets deliberately separate the migration owner, API, and
consumer identities. Never commit real credentials to this directory or to `.env`.
