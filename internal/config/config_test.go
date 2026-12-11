package config

import (
	"strings"
	"testing"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func metaEnv() map[string]string {
	return map[string]string{
		"STORM_NODE_ID":      "n1",
		"STORM_META_PEERS":   "n1=n1:7001,n2=n2:7001,n3=n3:7001",
		"STORM_TOKEN_CLIENT": "c", "STORM_TOKEN_WORKER": "w", "STORM_TOKEN_NODE": "n",
	}
}

func TestMetaLoadsWithDefaults(t *testing.T) {
	c, err := Load(Meta, env(metaEnv()))
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != ":7001" || c.DataDir != "/data" || c.LogLevel != "info" || len(c.MetaPeers) != 3 {
		t.Fatalf("valores inesperados: %+v", c)
	}
}

func TestAllProblemsAreReportedTogether(t *testing.T) {
	_, err := Load(Meta, env(map[string]string{"STORM_META_PEERS": "basura"}))
	if err == nil {
		t.Fatal("debía fallar")
	}
	for _, want := range []string{"STORM_META_PEERS", "STORM_NODE_ID", "STORM_TOKEN_CLIENT", "STORM_TOKEN_WORKER", "STORM_TOKEN_NODE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("falta mención a %s en: %v", want, err)
		}
	}
}

func TestMetaMustBeInItsOwnPeerList(t *testing.T) {
	e := metaEnv()
	e["STORM_NODE_ID"] = "n9"
	if _, err := Load(Meta, env(e)); err == nil || !strings.Contains(err.Error(), "incluir a este nodo") {
		t.Fatalf("error inesperado: %v", err)
	}
}

func TestWorkerNeedsOnlyWorkerTokenAndMeta(t *testing.T) {
	_, err := Load(Worker, env(map[string]string{
		"STORM_NODE_ID": "n2", "STORM_TOKEN_WORKER": "w", "STORM_META_PEERS": "n1=n1:7001",
	}))
	if err != nil {
		t.Fatal(err)
	}
}

func TestParsePeersRejectsBadInput(t *testing.T) {
	for _, bad := range []string{"n1", "N1=a:1", "n1=sinpuerto", "n1=a:1,n1=b:2"} {
		if _, err := ParsePeers(bad); err == nil {
			t.Errorf("%q debía fallar", bad)
		}
	}
}

func TestUnknownComponent(t *testing.T) {
	if _, err := Load("api", env(nil)); err == nil {
		t.Fatal("debía fallar")
	}
}
