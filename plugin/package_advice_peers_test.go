package plugin

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	adviceRootModule = "github.com/colony-2/pulse-provider-api"
	adviceSDKModule  = adviceRootModule + "/plugin"
	oldAdviceSDK     = "v0.0.0-20261128055456-17e5006a6b1d"
	oldAdviceRoot    = "v0.0.0-20261121205737-bd1a5c559150"
)

func advicePeerRead(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func advicePeerWrite(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}

func buildAdvicePeer(t *testing.T, candidate string, advised bool) string {
	t.Helper()
	consumer := t.TempDir()
	env := []string{candidateToolchain}
	advicePeerWrite(t, filepath.Join(consumer, "go.mod"), "module example.org/advicepeer\n\ngo 1.26.1\n\nrequire "+adviceSDKModule+" "+oldAdviceSDK+"\n")
	variant := "baseline.go"
	if advised {
		variant = "advised.go"
		command(t, consumer, env, "go", "mod", "edit", "-replace="+adviceSDKModule+"="+candidate, "-replace="+adviceRootModule+"="+filepath.Dir(candidate))
	}
	for _, source := range []string{"main.go", variant} {
		advicePeerWrite(t, filepath.Join(consumer, source), advicePeerRead(t, filepath.Join("testdata", "advicepeer", source)))
	}
	command(t, consumer, env, "go", "mod", "tidy")
	if !advised {
		if got := command(t, consumer, env, "go", "list", "-m", "-f", `{{.Version}}{{if .Replace}} replaced{{end}}`, adviceSDKModule, adviceRootModule); got != oldAdviceSDK+"\n"+oldAdviceRoot+"\n" {
			t.Fatal("unexpected baseline module versions", got)
		}
		if got := command(t, consumer, env, "go", "list", "-m", "-f", `{{if .Replace}}replaced{{end}}`, "all"); strings.Contains(got, "replaced") {
			t.Fatal("baseline must not use replacements", got)
		}
	}
	binary := filepath.Join(consumer, "peer")
	args := []string{"go", "build", "-o", binary}
	if advised {
		args = append(args, "-tags=advised")
	}
	command(t, consumer, env, append(args, ".")...)
	return binary
}

func TestSubmitPackageAdviceOldPeers(t *testing.T) {
	candidate, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	var downloaded struct {
		Dir    string
		Origin struct{ Hash string }
	}
	response := command(t, candidate, []string{candidateToolchain}, "go", "mod", "download", "-json", adviceSDKModule+"@"+oldAdviceSDK)
	if err := json.Unmarshal([]byte(response), &downloaded); err != nil || downloaded.Dir == "" || (downloaded.Origin.Hash != "" && downloaded.Origin.Hash != "17e5006a6b1d44b13d9dcf2a929707ec1388bd3a") {
		t.Fatalf("baseline download: %s (%v)", response, err)
	}
	oldPeer := buildAdvicePeer(t, candidate, false)
	newPeer := buildAdvicePeer(t, candidate, true)
	for _, transport := range []string{"process", "reverse"} {
		for _, direction := range []struct{ name, host, provider, wire, native string }{
			{"old-host", oldPeer, newPeer, "false", "absent"},
			{"old-provider", newPeer, oldPeer, "true", "unsupported"},
		} {
			t.Run(transport+"/"+direction.name, func(t *testing.T) {
				base := t.TempDir()
				events := filepath.Join(base, "events")
				output := command(t, base, nil, direction.host, transport, direction.provider, base, events)
				if strings.Count(output, "submit field7=") != 1 || !strings.Contains(output, "submit field7="+direction.wire+"\n") || !strings.Contains(output, "accepted mixed\n") {
					t.Fatal(output)
				}
				if observed := advicePeerRead(t, events); observed != "native advice="+direction.native+"\n" {
					t.Fatal(observed)
				}
				t.Logf("accepted with field 7 present=%s, one Submit and one native invocation", direction.wire)
			})
		}
	}
}
