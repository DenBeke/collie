package server_test

import (
	"reflect"
	"strings"
	"testing"

	"github.com/DenBeke/collie/internal/server"
)

var withoutAuth = server.AuthConfig{Disabled: true}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
		want server.Config
		// wantError is a part of the error message, or empty for no error.
		wantError string
	}{
		{
			name: "postgres",
			env:  map[string]string{"DATABASE_URL": "postgres://collie:secret@localhost/collie"},
			want: server.Config{Address: ":8080", DatabaseURL: "postgres://collie:secret@localhost/collie", DatabaseMaxConnections: 10, Auth: withoutAuth},
		},
		{
			name: "file, and another address",
			env:  map[string]string{"DATABASE_URL": "file:events.ndjson", "SERVER_ADDRESS": ":9000"},
			want: server.Config{Address: ":9000", DatabaseURL: "file:events.ndjson", DatabaseMaxConnections: 10, Auth: withoutAuth},
		},
		{
			name: "memory",
			env:  map[string]string{"DATABASE_URL": "memory:"},
			want: server.Config{Address: ":8080", DatabaseURL: "memory:", DatabaseMaxConnections: 10, Auth: withoutAuth},
		},
		{
			name: "postgres, with fewer connections",
			env:  map[string]string{"DATABASE_URL": "postgres://collie:secret@localhost/collie", "DATABASE_MAX_CONNECTIONS": "4"},
			want: server.Config{Address: ":8080", DatabaseURL: "postgres://collie:secret@localhost/collie", DatabaseMaxConnections: 4, Auth: withoutAuth},
		},
		{
			name:      "postgres, with too few connections",
			env:       map[string]string{"DATABASE_URL": "postgres://collie:secret@localhost/collie", "DATABASE_MAX_CONNECTIONS": "1"},
			wantError: "DATABASE_MAX_CONNECTIONS is 1, and it must be at least 2",
		},
		{
			name: "memory does not care about connections",
			env:  map[string]string{"DATABASE_URL": "memory:", "DATABASE_MAX_CONNECTIONS": "0"},
			want: server.Config{Address: ":8080", DatabaseURL: "memory:", DatabaseMaxConnections: 0, Auth: withoutAuth},
		},
		{name: "nothing set", env: nil, wantError: "DATABASE_URL is not set"},
		{name: "no scheme", env: map[string]string{"DATABASE_URL": "events.ndjson"}, wantError: "has no scheme"},
		{name: "unknown scheme", env: map[string]string{"DATABASE_URL": "sqlite:events.db"}, wantError: `unknown scheme "sqlite"`},
		{name: "file without a path", env: map[string]string{"DATABASE_URL": "file:"}, wantError: "names no file"},
		{name: "memory with a path", env: map[string]string{"DATABASE_URL": "memory:events"}, wantError: `just "memory:"`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Start from a clean slate, whatever the machine running the tests
			// has set.
			t.Setenv("SERVER_ADDRESS", "")
			t.Setenv("DATABASE_URL", "")
			t.Setenv("DATABASE_MAX_CONNECTIONS", "")
			t.Setenv("AUTH_DISABLED", "true")
			for name, value := range test.env {
				t.Setenv(name, value)
			}

			config, err := server.ConfigFromEnv()
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) {
					t.Fatalf("error is %v, want it to mention %q", err, test.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(config, test.want) {
				t.Errorf("config is %+v, want %+v", config, test.want)
			}
		})
	}
}

// A mistyped PostgreSQL URL still holds the password, and the error is logged.
func TestConfigFromEnv_ErrorHidesTheURL(t *testing.T) {
	t.Setenv("AUTH_DISABLED", "true")
	t.Setenv("DATABASE_URL", "postgre://collie:secret@localhost/collie")
	_, err := server.ConfigFromEnv()
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Errorf("error is %v", err)
	}
}
