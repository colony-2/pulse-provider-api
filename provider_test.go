package provider

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/colony-2/c2j-packages"
)

func TestLaunchPackagesJSON(t *testing.T) {
	const base = "ubuntu-24.04-arm64"
	refs := []string{"nix:jq", "uv:ruff", "nix:jq"}
	dependencies := []string{"requests", "rich", "requests"}
	for _, test := range []struct {
		name         string
		advice       *packages.Block
		wantPackages string
	}{
		{name: "no advice"},
		{name: "empty block", advice: &packages.Block{}, wantPackages: `{}`},
		{
			name:         "Python omitted",
			advice:       &packages.Block{Refs: refs},
			wantPackages: `{"refs":["nix:jq","uv:ruff","nix:jq"]}`,
		},
		{
			name:         "Python explicitly empty",
			advice:       &packages.Block{Refs: refs, Python: &packages.Python{}},
			wantPackages: `{"refs":["nix:jq","uv:ruff","nix:jq"],"python":{"dependencies":[]}}`,
		},
		{
			name: "ordered Python dependencies",
			advice: &packages.Block{Refs: refs, Python: &packages.Python{
				RequiresPython: ">=3.12",
				Dependencies:   dependencies,
			}},
			wantPackages: `{"refs":["nix:jq","uv:ruff","nix:jq"],"python":{"requires-python":">=3.12","dependencies":["requests","rich","requests"]}}`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			launch := Launch{Allocation: Allocation{Base: base}, Packages: test.advice}
			encoded, err := json.Marshal(launch)
			if err != nil {
				t.Fatal(err)
			}
			var fields map[string]any
			if err := json.Unmarshal(encoded, &fields); err != nil {
				t.Fatal(err)
			}
			if fields["base"] != base {
				t.Fatalf("base = %v, want %q", fields["base"], base)
			}
			if advice, present := fields["packages"]; test.wantPackages != "" {
				var want map[string]any
				if err := json.Unmarshal([]byte(test.wantPackages), &want); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(advice, want) {
					t.Fatalf("packages = %v, want %v", advice, want)
				}
			} else if present {
				t.Fatalf("nil advice must omit packages; got %v", advice)
			}
			var decoded Launch
			if err := json.Unmarshal(encoded, &decoded); err != nil {
				t.Fatal(err)
			}
			if decoded.Base != base {
				t.Fatalf("decoded base = %q, want %q", decoded.Base, base)
			}
			wantAdvice := test.advice
			if wantAdvice != nil && wantAdvice.Python != nil {
				wantAdvice = &packages.Block{Refs: wantAdvice.Refs, Python: wantAdvice.Python.Clone()}
			}
			if !reflect.DeepEqual(decoded.Packages, wantAdvice) {
				t.Fatalf("launch round trip changed advice: got %#v, want %#v", decoded.Packages, wantAdvice)
			}
		})
	}

	t.Run("literal empty Python object", func(t *testing.T) {
		var launch Launch
		if err := json.Unmarshal([]byte(`{"packages":{"python":{}}}`), &launch); err != nil {
			t.Fatal(err)
		}
		if launch.Packages == nil || launch.Packages.Python == nil || len(launch.Packages.Python.Dependencies) != 0 {
			t.Fatal("explicit empty Python object did not decode as an empty environment")
		}
	})
}
