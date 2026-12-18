package worker

import (
	"testing"
	"time"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestSettingsDefaultsMatchWorkersMD(t *testing.T) {
	s, err := LoadSettings(env(nil), "/data")
	if err != nil || s.Heartbeat != time.Second || s.SelfLease != 5*time.Second || s.ClaimPoll != 500*time.Millisecond ||
		s.RPCTimeout != time.Second || s.Slots != 1 || s.WorkDir != "/data/work" {
		t.Fatalf("%+v %v", s, err)
	}
}

func TestSettingsRejectsUnsafeSelfLease(t *testing.T) {
	// 1500 < 1000 + 1000: ni un latido perdido sería tolerable
	if _, err := LoadSettings(env(map[string]string{"STORM_WORKER_SELF_LEASE_MS": "1500"}), "/d"); err == nil {
		t.Fatal("debería rechazar una autoexpiración sin margen")
	}
	for _, bad := range []string{"0", "-5", "x"} {
		if _, err := LoadSettings(env(map[string]string{"STORM_WORKER_HEARTBEAT_MS": bad}), "/d"); err == nil {
			t.Errorf("aceptó heartbeat %q", bad)
		}
	}
}

func TestShutdownKillsRunnersWithoutReporting(t *testing.T) {
	g := newRig(t, nil)
	g.startJob()
	g.a.Shutdown()
	select {
	case <-g.r.killed:
	case <-time.After(2 * time.Second):
		t.Fatal("el runner no fue matado en el apagado")
	}
	if g.m.count("commit")+g.m.count("fail") != 0 {
		t.Fatal("el apagado no debe reportar")
	}
}

func TestOrderEndpointsSelfFirstThenSorted(t *testing.T) {
	peers := map[string]string{"n1": "a:1", "n2": "b:1", "n3": "c:1", "n4": "d:1", "n5": "e:1"}
	got := OrderEndpoints("n3", peers)
	want := []string{"c:1", "a:1", "b:1", "d:1", "e:1"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%v", got)
		}
	}
	if got := OrderEndpoints("nX", map[string]string{"n2": "b", "n1": "a"}); got[0] != "a" || len(got) != 2 {
		t.Fatalf("%v", got)
	}
}
