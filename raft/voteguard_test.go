package raft_test

import (
	"testing"
	"time"

	"github.com/Hellblazer704/raftkv/raft"
)

// silentTransport drops every outgoing RPC, so a node under test changes
// state only through the handlers the test calls.
type silentTransport struct{}

func (silentTransport) RequestVote(int, *raft.RequestVoteArgs, *raft.RequestVoteReply) bool {
	return false
}
func (silentTransport) AppendEntries(int, *raft.AppendEntriesArgs, *raft.AppendEntriesReply) bool {
	return false
}
func (silentTransport) InstallSnapshot(int, *raft.InstallSnapshotArgs, *raft.InstallSnapshotReply) bool {
	return false
}

const guardWindow = 400 * time.Millisecond

// startVoter boots node 0 of 3. Its own election timer is far longer than the
// guard, so it stays a follower throughout.
func startVoter(t *testing.T, st raft.Storage) *raft.Raft {
	t.Helper()
	applyCh := make(chan raft.ApplyMsg, 16)
	rf := raft.Make(0, 3, silentTransport{}, st, applyCh, raft.Config{
		ElectionTimeoutMin: guardWindow,
		ElectionTimeoutMax: time.Minute,
		Seed:               3, // first timeout drawn is many seconds
	})
	t.Cleanup(rf.Kill)
	return rf
}

func requestVote(rf *raft.Raft, term int) *raft.RequestVoteReply {
	reply := &raft.RequestVoteReply{}
	rf.HandleRequestVote(&raft.RequestVoteArgs{Term: term, CandidateID: 2, LastLogIndex: 100, LastLogTerm: term - 1}, reply)
	return reply
}

func heartbeat(t *testing.T, rf *raft.Raft, term int) {
	t.Helper()
	reply := &raft.AppendEntriesReply{}
	rf.HandleAppendEntries(&raft.AppendEntriesArgs{Term: term, LeaderID: 1}, reply)
	if !reply.Success {
		t.Fatalf("heartbeat rejected: %+v", reply)
	}
}

// assertGuarded checks that a vote is refused without adopting the
// candidate's term, then granted once the guard has run out.
func assertGuarded(t *testing.T, rf *raft.Raft, leaderTerm int) {
	t.Helper()
	if r := requestVote(rf, leaderTerm+1); r.VoteGranted || r.Term != leaderTerm {
		t.Fatalf("vote inside the guard window: %+v, want refused at term %d", r, leaderTerm)
	}
	time.Sleep(guardWindow + 50*time.Millisecond)
	if r := requestVote(rf, leaderTerm+1); !r.VoteGranted {
		t.Fatalf("vote after the guard window refused: %+v", r)
	}
}

func TestVoteRefusedAfterHeartbeat(t *testing.T) {
	t.Parallel()
	rf := startVoter(t, raft.NewMemoryStorage())
	heartbeat(t, rf, 5)
	assertGuarded(t, rf, 5)
}

func TestVoteRefusedAfterInstallSnapshot(t *testing.T) {
	t.Parallel()
	rf := startVoter(t, raft.NewMemoryStorage())
	rf.HandleInstallSnapshot(&raft.InstallSnapshotArgs{
		Term: 5, LeaderID: 1, LastIncludedIndex: 3, LastIncludedTerm: 4, Data: []byte("s"),
	}, &raft.InstallSnapshotReply{})
	assertGuarded(t, rf, 5)
}

// TestVoteRefusedAfterRestart: a crash must not erase the promise implied by
// acknowledging a leader.
func TestVoteRefusedAfterRestart(t *testing.T) {
	t.Parallel()
	st := raft.NewMemoryStorage()
	rf := startVoter(t, st)
	heartbeat(t, rf, 5)
	rf.Kill()
	assertGuarded(t, startVoter(t, st), 5)
}

// TestFreshNodeVotesImmediately: a node with no history cannot have
// acknowledged anyone, so first boot is not delayed.
func TestFreshNodeVotesImmediately(t *testing.T) {
	t.Parallel()
	if r := requestVote(startVoter(t, raft.NewMemoryStorage()), 1); !r.VoteGranted {
		t.Fatalf("fresh node refused its first vote: %+v", r)
	}
}
