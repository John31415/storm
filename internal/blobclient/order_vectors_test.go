package blobclient

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

// TestOrderVectors contrasta Order con testdata/order_vectors.json, que también lee el cliente
// Python (tests/unit/test_replica_client.py). Si Go y Python divergen, uno de los dos falla.
func TestOrderVectors(t *testing.T) {
	raw, err := os.ReadFile("../../testdata/order_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Peers []string `json:"peers"`
		Cases []struct {
			Self  string   `json:"self"`
			Key   string   `json:"key"`
			Order []string `json:"order"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	if len(v.Cases) == 0 {
		t.Fatal("sin casos")
	}
	peers := map[string]string{}
	for _, id := range v.Peers {
		peers[id] = id + ":7002"
	}
	for _, c := range v.Cases {
		cl := &Client{Self: c.Self, Peers: peers}
		if got := cl.Order(c.Key); !reflect.DeepEqual(got, c.Order) {
			t.Errorf("self=%q key=%q:\n go     %v\n python %v", c.Self, c.Key, got, c.Order)
		}
	}
}
