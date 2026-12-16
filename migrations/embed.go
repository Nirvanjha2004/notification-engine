package migrations

import "embed"

// FS embeds SQL migration files so services can run idempotent migrations on startup.
//
//go:embed *.up.sql
var FS embed.FS
