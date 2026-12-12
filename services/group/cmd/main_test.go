package main

import "testing"

func TestResolveFanoutThresholds(t *testing.T) {
	cases := []struct {
		name           string
		env            map[string]string
		wantThreshold  uint32
		wantHysteresis uint32
	}{
		{
			name:           "defaults",
			env:            map[string]string{},
			wantThreshold:  500,
			wantHysteresis: 400,
		},
		{
			name:           "small threshold auto adjusts hysteresis to threshold-2",
			env:            map[string]string{"GROUP_READ_FANOUT_THRESHOLD": "10"},
			wantThreshold:  10,
			wantHysteresis: 8,
		},
		{
			name:           "very small threshold clamps hysteresis to 1",
			env:            map[string]string{"GROUP_READ_FANOUT_THRESHOLD": "2"},
			wantThreshold:  2,
			wantHysteresis: 1,
		},
		{
			name: "explicit hysteresis respected",
			env: map[string]string{
				"GROUP_READ_FANOUT_THRESHOLD":   "10",
				"GROUP_WRITE_FANOUT_HYSTERESIS": "5",
			},
			wantThreshold:  10,
			wantHysteresis: 5,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotT, gotH := resolveFanoutThresholds(func(k string) (string, bool) {
				v, ok := tc.env[k]
				return v, ok
			})
			if gotT != tc.wantThreshold || gotH != tc.wantHysteresis {
				t.Fatalf("want (%d, %d), got (%d, %d)", tc.wantThreshold, tc.wantHysteresis, gotT, gotH)
			}
		})
	}
}
