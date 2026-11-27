package region

import (
	"context"
	"fmt"
	"sort"
	"time"
)

type Usage struct {
	RuleID      string
	Region      string
	WindowStart time.Time
	Used        int64
	ReportedAt  time.Time
}

// Coordinator is the boundary for eventual cross-region usage synchronization.
// A deployment supplies the transport and consistency policy for its regions.
type Coordinator interface {
	RegionalLimit(context.Context, string, string, int64) (int64, error)
	PublishUsage(context.Context, Usage) error
	GlobalUsage(context.Context, string, time.Time) (int64, error)
}

// PartitionQuota divides a global quota by positive region weights. Remainder
// units are assigned in sorted region order so every region computes the same
// deterministic partition and all regional partitions sum to the global cap.
func PartitionQuota(global int64, weights map[string]uint32) (map[string]int64, error) {
	if global < 0 || len(weights) == 0 {
		return nil, fmt.Errorf("global quota must be non-negative and region weights are required")
	}
	regions := make([]string, 0, len(weights))
	var totalWeight uint64
	for region, weight := range weights {
		if region == "" || weight == 0 {
			return nil, fmt.Errorf("region names and weights must be non-empty and positive")
		}
		regions = append(regions, region)
		totalWeight += uint64(weight)
	}
	sort.Strings(regions)
	partitions := make(map[string]int64, len(regions))
	var allocated int64
	for _, region := range regions {
		quota := int64(uint64(global) * uint64(weights[region]) / totalWeight)
		partitions[region] = quota
		allocated += quota
	}
	for remainder, i := global-allocated, 0; remainder > 0; remainder, i = remainder-1, i+1 {
		region := regions[i%len(regions)]
		partitions[region]++
	}
	return partitions, nil
}
