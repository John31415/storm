package nodeinit

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestDefaultSpecsHaveTheFourProcessesAndDefaultPorts(t *testing.T) {
	specs, err := DefaultSpecs(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, s := range specs {
		names = append(names, s.Name)
	}
	if strings.Join(names, ",") != "meta,store,worker,api" {
		t.Fatalf("procesos: %v", names)
	}
	if specs[0].Env[0] != "STORM_LISTEN=:7001" || specs[1].Env[0] != "STORM_LISTEN=:7002" || specs[2].Env[0] != "STORM_LISTEN=:7003" {
		t.Fatalf("puertos por defecto inesperados: %v", specs)
	}
	api := specs[3].Argv
	if api[0] != "uvicorn" || api[len(api)-1] != "8000" || api[len(api)-3] != "0.0.0.0" {
		t.Fatalf("comando de la API: %v", api)
	}
}

func TestSpecsAreConfigurableAndValidated(t *testing.T) {
	specs, err := DefaultSpecs(env(map[string]string{"STORM_BIN_DIR": "/opt/b", "STORM_META_LISTEN": ":9001"}))
	if err != nil || specs[0].Argv[0] != "/opt/b/storm-meta" || specs[0].Listen != ":9001" {
		t.Fatalf("%v %v", specs[0], err)
	}
	if _, err := DefaultSpecs(env(map[string]string{"STORM_STORE_LISTEN": "basura"})); err == nil {
		t.Fatal("debía rechazar una dirección inválida")
	}
}

func TestPolicyDefaultsToNeverRestart(t *testing.T) {
	p, err := LoadPolicy(env(nil))
	if err != nil || p.Restart != RestartNever || p.Delay != time.Second || p.MaxRestarts != 3 {
		t.Fatalf("%+v %v", p, err)
	}
	if _, err := LoadPolicy(env(map[string]string{"STORM_NODEINIT_RESTART": "always"})); err == nil {
		t.Fatal("debía rechazar un valor desconocido")
	}
	if _, err := LoadPolicy(env(map[string]string{"STORM_NODEINIT_RESTART_DELAY": "xx"})); err == nil {
		t.Fatal("debía rechazar una duración inválida")
	}
}

func TestCheckReportsEachProcess(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer up.Close()
	sick := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }))
	defer sick.Close()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	closed := ln.Addr().String()
	ln.Close()

	res := Check(context.Background(), []Spec{
		{Name: "meta", Listen: strings.TrimPrefix(up.URL, "http://")},
		{Name: "store", Listen: strings.TrimPrefix(sick.URL, "http://")},
		{Name: "worker", Listen: closed},
		{Name: "sin-puerto"},
	}, time.Second)
	if len(res) != 3 || !res[0].OK || res[1].OK || res[2].OK {
		t.Fatalf("resultados inesperados: %+v", res)
	}
	if res[1].Detail != "HTTP 500" {
		t.Fatalf("detalle: %q", res[1].Detail)
	}
}
