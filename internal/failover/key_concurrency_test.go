package failover

import (
	"sync"
	"testing"
)

func TestKeySnapshots(t *testing.T) {
	s := newKeyStore()
	k, err := s.Create("test")
	if err != nil {
		t.Fatal(err)
	}
	id := KeyHandle(k.ID)
	before, _ := s.Get(id)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if err := s.Update(id, func(k *APIKey) { k.Disabled = true; k.Models = map[string]KeyModelScope{"m": {}} }); err != nil {
					t.Error(err)
				}
				snap, _ := s.Get(id)
				if !snap.Disabled || !snap.allowsModel("m") {
					t.Error("inconsistent snapshot")
				}
			}
		}()
	}
	wg.Wait()
	if before.Disabled || before.Models != nil {
		t.Fatal("published snapshot mutated")
	}
}
