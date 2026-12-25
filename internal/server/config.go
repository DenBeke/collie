package server

import (
	"errors"
	"fmt"
	"strings"

	"github.com/caarlos0/env/v11"
)

// Config is everything the server needs to know to start. ConfigFromEnv reads
// it from environment variables.
type Config struct {
	// Address is where the server listens. The default only accepts
	// connections from this machine, because the server has no authentication
	// yet. Set it to ":8080" to listen on every interface.
	Address string `env:"SERVER_ADDRESS" envDefault:"127.0.0.1:8080"`

	// DatabaseURL says where the data is kept. The part before the colon picks
	// the backend:
	//
	//	postgres://user:password@host/database   PostgreSQL, for a real deployment
	//	file:events.ndjson                       one local file, survives restarts
	//	file:///var/lib/collie/events.ndjson     the same, with an absolute path
	//	memory:                                  in memory, gone when the server stops
	DatabaseURL string `env:"DATABASE_URL"`
}

// ConfigFromEnv loads the config from environment variables and checks that
// DATABASE_URL names a backend the server knows.
func ConfigFromEnv() (Config, error) {
	config, err := env.ParseAs[Config]()
	if err != nil {
		return config, err
	}
	if _, err := parseDatabaseURL(config.DatabaseURL); err != nil {
		return config, err
	}
	return config, nil
}

// The backends a DATABASE_URL can name.
const (
	backendPostgres = "postgres"
	backendFile     = "file"
	backendMemory   = "memory"
)

// database is a DATABASE_URL taken apart.
type database struct {
	// backend is one of the backend constants.
	backend string
	// postgresURL is the connection string, when backend is backendPostgres.
	postgresURL string
	// filePath is the path of the event file, when backend is backendFile.
	filePath string
}

const databaseURLForms = `it must look like "postgres://user:password@host/database", "file:events.ndjson" or "memory:"`

// parseDatabaseURL works out which backend a DATABASE_URL names. Its errors
// never repeat the URL itself, because a PostgreSQL URL holds a password and
// errors end up in logs.
func parseDatabaseURL(databaseURL string) (database, error) {
	if databaseURL == "" {
		return database{}, errors.New("DATABASE_URL is not set: " + databaseURLForms)
	}
	scheme, rest, found := strings.Cut(databaseURL, ":")
	if !found {
		return database{}, errors.New("DATABASE_URL has no scheme: " + databaseURLForms)
	}
	// "file:///path" and "memory://" are as good as "file:/path" and "memory:".
	rest = strings.TrimPrefix(rest, "//")

	switch scheme {
	case "postgres", "postgresql":
		return database{backend: backendPostgres, postgresURL: databaseURL}, nil
	case "file":
		if rest == "" {
			return database{}, errors.New(`DATABASE_URL names no file: write it as "file:events.ndjson"`)
		}
		return database{backend: backendFile, filePath: rest}, nil
	case "memory":
		if rest != "" {
			return database{}, errors.New(`DATABASE_URL for the memory backend is just "memory:"`)
		}
		return database{backend: backendMemory}, nil
	default:
		return database{}, fmt.Errorf("DATABASE_URL has the unknown scheme %q: %s", scheme, databaseURLForms)
	}
}
