package region

import "testing"

func TestPartitionQuotaConservesGlobalLimitDeterministically(t *testing.T) {
	got, err := PartitionQuota(1000, map[string]uint32{"us": 5, "eu": 3, "apac": 2})
	if err != nil {
		t.Fatal(err)
	}
	if got["us"] != 500 || got["eu"] != 300 || got["apac"] != 200 {
		t.Fatalf("partitions = %#v", got)
	}
	uneven, err := PartitionQuota(2, map[string]uint32{"us": 1, "eu": 1, "apac": 1})
	if err != nil || uneven["apac"]+uneven["eu"]+uneven["us"] != 2 || uneven["apac"] != 1 {
		t.Fatalf("deterministic remainder partitions=%#v err=%v", uneven, err)
	}
}

func TestPartitionQuotaRejectsBadWeights(t *testing.T) {
	if _, err := PartitionQuota(5, map[string]uint32{"us": 0}); err == nil {
		t.Fatal("expected zero weight to fail")
	}
}
