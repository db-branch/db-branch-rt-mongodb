package main

import (
	"context"
	"testing"

	pb "github.com/db-branch/db-branch/pkg/ext/proto/runtime/v1"
)

func TestDescribe_MongoDB仕様とCapabilityを返す(t *testing.T) {
	m := newModule()
	spec, err := m.Describe(context.Background(), &pb.DescribeRequest{})
	if err != nil {
		t.Fatalf("Describe: %v", err)
	}
	if spec.Engine != "mongodb" || spec.DisplayName != "MongoDB" || spec.RunAsUser != "db-branch-rt-mongodb" {
		t.Fatalf("unexpected spec identity: %+v", spec)
	}
	if spec.ZfsProps["recordsize"] != "16K" || spec.ZfsProps["compression"] != "lz4" {
		t.Fatalf("unexpected zfs_props: %+v", spec.ZfsProps)
	}
	if len(spec.Protocols) != 1 || spec.Protocols[0].Name != "mongodb" || !spec.Protocols[0].Primary {
		t.Fatalf("unexpected protocols: %+v", spec.Protocols)
	}
	c := spec.Capabilities
	if !c.Checkpoints || !c.LiveFreeze || !c.Upgrade || !c.SourceDump {
		t.Fatalf("expected core mongodb capabilities enabled: %+v", c)
	}
	if c.Query || c.BranchMerge || c.HistoryRecord || c.UpdateStats || c.InstanceMetrics {
		t.Fatalf("expected unsupported capabilities disabled: %+v", c)
	}
}
