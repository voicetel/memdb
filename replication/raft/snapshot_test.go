package raft_test

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"

	memraft "github.com/voicetel/memdb/replication/raft"
)

// stateDB is a state machine whose state is the statements it applied, in
// order: Serialize writes them one a line and Restore replaces them, so a
// snapshot's content and what each node holds can be compared.
type stateDB struct {
	mu    sync.Mutex
	state []string
}

func (d *stateDB) ExecLocal(sql string, _ ...any) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.state = append(d.state, sql)
	return nil
}

func (d *stateDB) Serialize() ([]byte, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return []byte(strings.Join(d.state, "\n")), nil
}

func (d *stateDB) Restore(data []byte) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.state = nil
	if len(data) > 0 {
		d.state = strings.Split(string(data), "\n")
	}
	return nil
}

func (d *stateDB) holds() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.state)
}

type snapshotNode struct {
	node *memraft.Node
	db   *stateDB
}

// snapshotCluster starts three voters on fresh directories and returns them
// with the leader first.
func snapshotCluster(t *testing.T) []snapshotNode {
	t.Helper()
	tlsCfg := generateTLSConfig(t)
	ids := []string{"n1", "n2", "n3"}
	raftAddrs := make([]string, len(ids))
	peers := make([]string, len(ids))
	for i, id := range ids {
		raftAddrs[i] = pickFreeAddr(t)
		peers[i] = id + "=" + raftAddrs[i]
	}
	nodes := make([]snapshotNode, len(ids))
	for i, id := range ids {
		db := &stateDB{}
		node, err := memraft.NewNode(db, memraft.NodeConfig{
			NodeID:    id,
			BindAddr:  raftAddrs[i],
			Peers:     peers,
			DataDir:   t.TempDir(),
			TLSConfig: tlsCfg,
			// See newTestNodeWithForward for why these are generous.
			HeartbeatTimeout: 1500 * time.Millisecond,
			ElectionTimeout:  1500 * time.Millisecond,
			CommitTimeout:    10 * time.Millisecond,
			ApplyTimeout:     10 * time.Second,
		})
		if err != nil {
			t.Fatalf("NewNode %s: %v", id, err)
		}
		t.Cleanup(func() { _ = node.Shutdown() })
		nodes[i] = snapshotNode{node: node, db: db}
	}
	waitFor(t, "a leader", 20*time.Second, func() bool {
		for i, n := range nodes {
			if n.node.IsLeader() {
				nodes[0], nodes[i] = nodes[i], nodes[0]
				return true
			}
		}
		return false
	})
	return nodes
}

// waitForState waits until every node holds exactly want.
func waitForState(t *testing.T, nodes []snapshotNode, want ...string) {
	t.Helper()
	waitFor(t, "every node to hold "+strings.Join(want, ", "), 20*time.Second, func() bool {
		for _, n := range nodes {
			if !slices.Equal(n.db.holds(), want) {
				return false
			}
		}
		return true
	})
}

// TestNode_SnapshotFromAFollowerRestoresIntoANewCluster takes a snapshot on a
// follower of one cluster while it runs, and restores it through the leader of
// a second, which held other state: every voter of the second then holds
// exactly the first's state, and carries on writing from it. A follower cannot
// restore.
func TestNode_SnapshotFromAFollowerRestoresIntoANewCluster(t *testing.T) {
	old := snapshotCluster(t)
	for _, sql := range []string{"INSERT a", "INSERT b"} {
		if err := old[0].node.Exec(sql); err != nil {
			t.Fatalf("Exec %s: %v", sql, err)
		}
	}
	waitForState(t, old, "INSERT a", "INSERT b")

	var snap bytes.Buffer
	info, err := old[1].node.Snapshot(&snap)
	if err != nil {
		t.Fatalf("Snapshot on a follower: %v", err)
	}
	if snap.String() != "INSERT a\nINSERT b" {
		t.Errorf("the snapshot holds %q", snap.String())
	}
	if info.Index == 0 || info.Term == 0 || info.Size != int64(snap.Len()) {
		t.Errorf("Snapshot info = %+v for %d bytes", info, snap.Len())
	}
	// The follower is still a follower, and the cluster still writes.
	if old[1].node.IsLeader() {
		t.Error("the follower became leader")
	}
	if err := old[0].node.Exec("INSERT c"); err != nil {
		t.Fatalf("Exec after the snapshot: %v", err)
	}
	waitForState(t, old, "INSERT a", "INSERT b", "INSERT c")

	fresh := snapshotCluster(t)
	if err := fresh[0].node.Exec("INSERT replaced"); err != nil {
		t.Fatal(err)
	}
	waitForState(t, fresh, "INSERT replaced")

	err = fresh[1].node.Restore(bytes.NewReader(snap.Bytes()), 5*time.Second)
	if !errors.Is(err, memraft.ErrNotLeader) || !errors.Is(err, hraft.ErrNotLeader) {
		t.Errorf("Restore on a follower = %v, want ErrNotLeader", err)
	}
	waitForState(t, fresh, "INSERT replaced")

	if err := fresh[0].node.Restore(bytes.NewReader(snap.Bytes()), 5*time.Second); err != nil {
		t.Fatalf("Restore on the leader: %v", err)
	}
	waitForState(t, fresh, "INSERT a", "INSERT b")
	if err := fresh[0].node.Exec("INSERT after"); err != nil {
		t.Fatalf("Exec after the restore: %v", err)
	}
	waitForState(t, fresh, "INSERT a", "INSERT b", "INSERT after")
}

// TestNode_SnapshotWithNothingApplied: a node that has applied nothing, here
// one waiting to be added to a cluster, has no snapshot to give.
func TestNode_SnapshotWithNothingApplied(t *testing.T) {
	raftAddr, fwdAddr := pickFreeAddr(t), pickFreeAddr(t)
	n := joinTestNode(t, "n1", generateTLSConfig(t), raftAddr, fwdAddr, t.TempDir(),
		[]string{"n1=" + raftAddr}, []string{"n1=" + fwdAddr}, true, &mockDB{})
	var snap bytes.Buffer
	_, err := n.Snapshot(&snap)
	if !errors.Is(err, memraft.ErrNothingToSnapshot) || !errors.Is(err, hraft.ErrNothingNewToSnapshot) {
		t.Errorf("Snapshot = %v, want ErrNothingToSnapshot", err)
	}
	if snap.Len() != 0 {
		t.Errorf("Snapshot wrote %d bytes", snap.Len())
	}
}

// TestNode_SnapshotAndRestoreAfterShutdown: a node that has shut down takes no
// snapshot and restores nothing, and says why rather than that it is empty or
// not the leader.
func TestNode_SnapshotAndRestoreAfterShutdown(t *testing.T) {
	nodes := snapshotCluster(t)
	if err := nodes[0].node.Exec("INSERT a"); err != nil {
		t.Fatal(err)
	}
	waitForState(t, nodes, "INSERT a")
	leader := nodes[0].node
	if err := leader.Shutdown(); err != nil {
		t.Fatal(err)
	}
	_, err := leader.Snapshot(&bytes.Buffer{})
	if !errors.Is(err, hraft.ErrRaftShutdown) || errors.Is(err, memraft.ErrNothingToSnapshot) {
		t.Errorf("Snapshot after Shutdown = %v, want raft.ErrRaftShutdown", err)
	}
	err = leader.Restore(strings.NewReader("INSERT a"), time.Second)
	if !errors.Is(err, hraft.ErrRaftShutdown) || errors.Is(err, memraft.ErrNotLeader) {
		t.Errorf("Restore after Shutdown = %v, want raft.ErrRaftShutdown", err)
	}
}

// failingWriter refuses every write.
type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

// failingReader fails its first read.
type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("read failed") }

// TestNode_SnapshotAndRestoreReportIOFailures: a writer that fails ends
// Snapshot with its error, and a reader that fails ends Restore before Raft is
// asked to restore anything.
func TestNode_SnapshotAndRestoreReportIOFailures(t *testing.T) {
	nodes := snapshotCluster(t)
	if err := nodes[0].node.Exec("INSERT a"); err != nil {
		t.Fatal(err)
	}
	waitForState(t, nodes, "INSERT a")
	if _, err := nodes[1].node.Snapshot(failingWriter{}); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Errorf("Snapshot to a failing writer = %v", err)
	}
	if err := nodes[0].node.Restore(failingReader{}, 5*time.Second); err == nil || !strings.Contains(err.Error(), "read failed") {
		t.Errorf("Restore from a failing reader = %v", err)
	}
	if err := nodes[0].node.Exec("INSERT b"); err != nil {
		t.Fatal(err)
	}
	waitForState(t, nodes, "INSERT a", "INSERT b")
}
