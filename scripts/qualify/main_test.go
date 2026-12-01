package main

import "testing"

func TestRequirePostgreSQL(t *testing.T) {
	for _, version := range []string{"18.0", "18.6\n", "19.0", "19.1 (Debian 19.1-1.pgdg13+1)", " 100.2 "} {
		if err := requirePostgreSQL(version); err != nil {
			t.Errorf("%q: %v", version, err)
		}
	}
	for _, version := range []string{"", "17.7", "9.6.24", "18", "18.", "18beta1", "postgres 19.0"} {
		if err := requirePostgreSQL(version); err == nil {
			t.Errorf("accepted %q", version)
		}
	}
}
