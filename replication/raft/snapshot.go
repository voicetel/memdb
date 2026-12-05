package raft

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"time"

	hraft "github.com/hashicorp/raft"
)

// SnapshotInfo describes a snapshot Node.Snapshot wrote: the last log index
// and term it covers, and its length in bytes.
type SnapshotInfo struct {
	Index uint64
	Term  uint64
	Size  int64
}

// ErrNothingToSnapshot is returned by Snapshot on a node that has applied no
// log entry yet, so has no state to write. errors.Is also matches
// hashicorp/raft's own raft.ErrNothingNewToSnapshot.
var ErrNothingToSnapshot = errors.New("raft: nothing to snapshot")

// Snapshot takes a Raft snapshot on this node and writes it to w: the state
// machine as of the last entry this node applied, as the DB's Serialize
// produced it. It works on any voter, so a backup can be taken from a follower
// without stopping writes or touching the leader. Raft keeps the snapshot as
// it would one of its own, so it also compacts this node's log. The snapshot
// store checks the snapshot's checksum as it opens it, before anything is
// written to w.
//
// It fails with ErrNothingToSnapshot on a node that has applied nothing, and
// with another error while a membership change is still being applied; retry
// then. Restore loads what it wrote.
func (n *Node) Snapshot(w io.Writer) (SnapshotInfo, error) {
	f := n.raft.Snapshot()
	if err := f.Error(); err != nil {
		if errors.Is(err, hraft.ErrNothingNewToSnapshot) {
			return SnapshotInfo{}, fmt.Errorf("raft node: snapshot: %w: %w", ErrNothingToSnapshot, err)
		}
		return SnapshotInfo{}, fmt.Errorf("raft node: snapshot: %w", err)
	}
	meta, rc, err := f.Open()
	if err != nil {
		return SnapshotInfo{}, fmt.Errorf("raft node: open snapshot: %w", err)
	}
	defer func() { _ = rc.Close() }()
	if _, err := io.Copy(w, rc); err != nil {
		return SnapshotInfo{}, fmt.Errorf("raft node: write snapshot %s: %w", meta.ID, err)
	}
	return SnapshotInfo{Index: meta.Index, Term: meta.Term, Size: meta.Size}, nil
}

// Restore loads a snapshot Snapshot wrote, on the leader, and replicates it:
// the state machine of every voter becomes the snapshot's, and the cluster
// carries on from it. Whatever the cluster held before is replaced. The
// cluster keeps its current membership, not the one the snapshot was taken
// under, so a new cluster can load a backup of an old one. Raft forces the
// snapshot onto the followers by leaving a gap in the log after it.
//
// It returns once the restore is applied on the leader and a new entry after
// it has been committed, which shows a majority holds the restored state.
// timeout bounds the wait for Raft to take the restore up, not the restore
// itself. Called on a node that is not the leader it fails with ErrNotLeader,
// and nothing changes.
func (n *Node) Restore(r io.Reader, timeout time.Duration) error {
	var data bytes.Buffer
	if _, err := data.ReadFrom(r); err != nil {
		return fmt.Errorf("raft node: restore: read the snapshot: %w", err)
	}
	meta := &hraft.SnapshotMeta{Version: hraft.SnapshotVersionMax, Size: int64(data.Len())}
	if err := n.raft.Restore(meta, &data, timeout); err != nil {
		return fmt.Errorf("raft node: restore: %w", notLeader(err))
	}
	return nil
}
