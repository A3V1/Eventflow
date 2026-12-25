package main

import "testing"

func TestTenantConfig(t *testing.T) {
	t.Setenv("TENANT_IDS", "blue,red")
	t.Setenv("TENANT_KEYS", "")
	if _, err := configure("gateway"); err == nil {
		t.Fatal("missing credentials accepted")
	}
	if a, err := configure("inventory"); err != nil || len(a) != 2 || a[1].Service.Tenant != "red" {
		t.Fatal(a, err)
	}
	t.Setenv("TENANT_KEYS", `{"blue":{"api":"b","admin":"ba","rate":2,"daily":10},"red":{"api":"r","admin":"ra","rate":1,"daily":5}}`)
	if a, err := configure("gateway"); err != nil || len(a) != 2 || a[0].Rate != 2 || a[1].Daily != 5 {
		t.Fatal(err)
	}
	for _, ids := range []string{"blue,blue", "blue,green", "blue,", "blue,Red", ""} {
		t.Setenv("TENANT_IDS", ids)
		if _, err := configure("gateway"); err == nil {
			t.Fatal(ids)
		}
	}
	t.Setenv("TENANT_IDS", "blue,red")
	t.Setenv("TENANT_KEYS", `{"blue":{"api":"b","admin":"ba","rate":2,"daily":10},"red":{"api":"ba","admin":"ra","rate":1,"daily":5}}`)
	if _, err := configure("gateway"); err == nil {
		t.Fatal("duplicate credentials accepted")
	}
}
