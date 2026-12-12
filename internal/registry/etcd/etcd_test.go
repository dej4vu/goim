package etcd

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.etcd.io/etcd/client/v3/naming/endpoints"
)

func TestServiceTargetAndGRPCDialTarget(t *testing.T) {
	assert.Equal(t, "goim/prod/sh001/logic", ServiceTarget("/goim/", "/prod/", "sh001", ServiceLogic))
	assert.Equal(t, "etcd:///goim/dev/default/comet", GRPCDialTarget("", "", "", ServiceComet))
}

func TestDecodeAndSnapshotInstances(t *testing.T) {
	ep1 := endpoints.Endpoint{
		Addr: "10.0.0.2:3109",
		Metadata: map[string]any{
			"server_id": "comet-b",
			"region":    "sh",
			"zone":      "sh001",
			"weight":    10,
		},
	}
	ep2 := endpoints.Endpoint{
		Addr: "10.0.0.1:3109",
	}
	m := map[string]*Instance{
		"goim/dev/sh001/comet/comet-b": decodeInstance("goim/dev/sh001/comet/comet-b", ep1),
		"goim/dev/sh001/comet/comet-a": decodeInstance("goim/dev/sh001/comet/comet-a", ep2),
	}
	snap := snapshotInstances(m)
	assert.Len(t, snap, 2)
	assert.Equal(t, "comet-a", snap[0].ServerID)
	assert.Equal(t, "10.0.0.1:3109", snap[0].Addr)
	assert.Equal(t, "comet-b", snap[1].ServerID)
	assert.Equal(t, int64(10), snap[1].Weight)
}
