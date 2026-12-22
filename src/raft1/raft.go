package raft

import (
	"bytes"
	"sync"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester1"
)

type Role int

const (
	FOLLOWER  Role = iota
	CANDIDATE Role = iota
	LEADER    Role = iota
)

type PeerId int
type TermNo int
type LogIndex int

const NO_PEER = PeerId(-1)

type Raft struct {
	mu        sync.Mutex
	peers     []*labrpc.ClientEnd
	persister *tester.Persister

	ticker Timer
	me     PeerId
	role   Role

	currentTerm TermNo

	votedFor      PeerId
	receivedVotes Set[PeerId]
	electionTimer Timer

	log                Log[interface{}]
	replicationTracker replicationTracker

	commitAt    LogIndex // where the current commit-mark is
	lastApplied LogIndex // what was the last command sent to application to really do
	applyChMu   sync.Mutex
	applyCh     chan raftapi.ApplyMsg
}

type replicationTracker struct {
	sent  []LogIndex // latest log index sent over to i-th follower
	acked []LogIndex // latest log index acked by i-th follower
}

func newReplicationTracker(peerCount int, lastLogIndex LogIndex) replicationTracker {
	sent := make([]LogIndex, peerCount)
	acked := make([]LogIndex, peerCount)
	for i := range sent {
		sent[i] = lastLogIndex
		acked[i] = 0
	}
	return replicationTracker{
		sent:  sent,
		acked: acked,
	}
}

func (r *replicationTracker) recordSuccessfullyReplicated(follower PeerId, upTo LogIndex) {
	r.sent[follower] = upTo
	r.acked[follower] = upTo
}

func (r *replicationTracker) stepDownFor(follower PeerId) LogIndex {
	r.sent[follower]--
	return r.sent[follower]
}

func (r *replicationTracker) ackedIndex(follower PeerId, index LogIndex) bool {
	return r.acked[follower] >= index
}

// GetState Return current term and whether is leader
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return int(rf.currentTerm), rf.role == LEADER
}

func (rf *Raft) followIfFellBack(incomingTerm TermNo) bool {
	if incomingTerm > rf.currentTerm {
		rf.currentTerm = incomingTerm
		rf.role = FOLLOWER
		rf.votedFor = NO_PEER
		rf.receivedVotes.Clear()
		rf.electionTimer.WindUp()
		rf.persist()
		return true
	}
	return false
}

// Voting RPC

type RequestVoteArgs struct {
	Candidate       PeerId
	CandidateTerm   TermNo
	LastLoggedIndex LogIndex
	LastLoggedTerm  TermNo
}

type RequestVoteReply struct {
	Voter     PeerId
	VoterTerm TermNo
	Voted     bool
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	*reply = RequestVoteReply{
		Voted:     rf.processRequestVoteArgs(args),
		Voter:     rf.me,
		VoterTerm: rf.currentTerm,
	}
}

func (rf *Raft) processRequestVoteArgs(args *RequestVoteArgs) bool {
	_ = rf.followIfFellBack(args.CandidateTerm)
	if args.CandidateTerm < rf.currentTerm {
		return false
	}
	iCanVoteForThem :=
		rf.votedFor == NO_PEER || rf.votedFor == args.Candidate
	iApproveOfTheirLog :=
		rf.log.LastLoggedTerm() < args.LastLoggedTerm ||
			rf.log.LastLoggedTerm() == args.LastLoggedTerm &&
				rf.log.LastLoggedIndex() <= args.LastLoggedIndex
	if iCanVoteForThem && iApproveOfTheirLog {
		rf.votedFor = args.Candidate
		rf.persist()
		rf.electionTimer.WindUp()
		return true
	} else {
		return false
	}
}

func (rf *Raft) processRequestVoteReply(reply *RequestVoteReply) {
	rf.mu.Lock()
	if rf.followIfFellBack(reply.VoterTerm) {
		rf.mu.Unlock()
		return
	}
	if reply.VoterTerm != rf.currentTerm {
		rf.mu.Unlock()
		return
	}
	shouldReplicate := false
	if reply.Voted {
		rf.receivedVotes.Add(reply.Voter)
		shouldReplicate = rf.tryToPromoteMyself()
	}
	rf.mu.Unlock()
	if shouldReplicate {
		rf.replicateToAll()
	}
}

// Replicate log RPC

type ReplicateLogArgs[T any] struct {
	Leader         PeerId
	LeaderTerm     TermNo
	PrevLogIndex   LogIndex
	PrevLogTerm    TermNo
	Entries        []LogEntry[T]
	LeaderCommitAt LogIndex
}

type ReplicateLogReply struct {
	Follower          PeerId
	FollowerTerm      TermNo
	Replicated        bool
	ReplicatedToIndex LogIndex
}

func (rf *Raft) ReplicateLog(args *ReplicateLogArgs[interface{}], reply *ReplicateLogReply) {
	ok, idx := rf.processReplicateLogArgs(args)
	rf.mu.Lock()
	*reply = ReplicateLogReply{
		Replicated:        ok,
		ReplicatedToIndex: idx,
		Follower:          rf.me,
		FollowerTerm:      rf.currentTerm,
	}
	rf.mu.Unlock()
	rf.applyCommittedEntries()
}

func (rf *Raft) processReplicateLogArgs(args *ReplicateLogArgs[interface{}]) (bool, LogIndex) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	// we don't recognise them as current leader
	if args.LeaderTerm < rf.currentTerm {
		return false, 0
	}
	// leader ok, not starting an election
	if args.LeaderTerm == rf.currentTerm {
		rf.electionTimer.WindUp()
		rf.role = FOLLOWER
	}
	_ = rf.followIfFellBack(args.LeaderTerm)

	// bad replication, should cut earlier
	if !rf.log.Has(args.PrevLogIndex) {
		return false, 0
	}
	prevLogEntry := rf.log.At(args.PrevLogIndex)
	// seems that logs are out of sync at that point
	if prevLogEntry.Term != args.PrevLogTerm {
		return false, 0
	}

	// we see that args.PrevLogIndex is the agreement point,
	// therefore we can safely continue writing from there,
	// if overwrites will happen --- it's ok, we accept what
	// our leader says
	// [ ] [ ] [ ] [ ] [ ] [ ]
	//              \  /
	// prevLogIndex /  \ discard that and all that follows
	// or maybe:
	// [ ] [ ] [ ] [ ]
	//              \  ^
	// prevLogIndex /  \ nothing follows, we are good
	index := args.PrevLogIndex + 1
	offset := 0
	for _, ent := range args.Entries {
		if !rf.log.Has(index) {
			break
		}
		if rf.log.At(index).Term != ent.Term {
			rf.log.DiscardFrom(index)
			break
		}
		index++
		offset++
	}

	// append new
	for _, ent := range args.Entries[offset:] {
		rf.log.Append(ent)
	}
	rf.persist()

	lastLogged := rf.log.LastLoggedIndex()
	if args.LeaderCommitAt > rf.commitAt {
		rf.commitAt = min(args.LeaderCommitAt, lastLogged)
	}

	return true, args.PrevLogIndex + LogIndex(len(args.Entries))
}

// Decide if replication was successful. If not, return new index to retry, else -1
func (rf *Raft) processReplicateLogReply(reply *ReplicateLogReply) LogIndex {
	if rf.followIfFellBack(reply.FollowerTerm) {
		return -1
	}

	if reply.Replicated {
		rf.replicationTracker.recordSuccessfullyReplicated(reply.Follower, reply.ReplicatedToIndex)
		return -1
	} else {
		return rf.replicationTracker.stepDownFor(reply.Follower)
	}
}

// Election logic

func (rf *Raft) tryToPromoteMyself() bool {
	hasQuorum := rf.receivedVotes.Count() > len(rf.peers)/2
	if hasQuorum && rf.role == CANDIDATE {
		rf.role = LEADER
		rf.receivedVotes.Clear()
		rf.replicationTracker = newReplicationTracker(len(rf.peers), rf.log.LastLoggedIndex())
		rf.replicationTracker.ackedIndex(rf.me, rf.log.LastLoggedIndex())
		return true
	}
	return false
}

func (rf *Raft) maybeStartElections() {
	rf.mu.Lock()
	if rf.role == LEADER || !rf.electionTimer.ShouldFireNow() {
		rf.mu.Unlock()
		return
	}
	rf.role = CANDIDATE
	rf.votedFor = rf.me
	rf.receivedVotes.Clear()
	rf.receivedVotes.Add(rf.me)
	rf.currentTerm++
	rf.persist()
	rf.electionTimer.WindUp()
	args := RequestVoteArgs{
		Candidate:       rf.me,
		CandidateTerm:   rf.currentTerm,
		LastLoggedTerm:  rf.log.LastLoggedTerm(),
		LastLoggedIndex: rf.log.LastLoggedIndex(),
	}

	// one-node cluster edge case
	if rf.tryToPromoteMyself() {
		rf.mu.Unlock()
		rf.replicateToAll()
		return
	}

	rf.mu.Unlock()
	rf.requestVotesFromAll(args)
}

func (rf *Raft) requestVotesFromAll(args RequestVoteArgs) {
	for i, peer := range rf.peers {
		if PeerId(i) == rf.me {
			continue
		}
		p := peer // because go hates programmers
		go func() {
			var reply RequestVoteReply
			if p.Call("Raft.RequestVote", &args, &reply) {
				rf.processRequestVoteReply(&reply)
			}
		}()
	}
}

// Replication logic

func (rf *Raft) replicateTo(follower PeerId) {
	rf.mu.Lock()
	if rf.role != LEADER {
		rf.mu.Unlock()
		return
	}
	sent := rf.replicationTracker.sent[follower]
	for sent != -1 { // TODO do we really need this loop or it's better to wait
		// for the next replication timer pass?
		if !rf.log.Has(sent) {
			rf.mu.Unlock()
			return
		}
		args := ReplicateLogArgs[interface{}]{
			Leader:         rf.me,
			LeaderTerm:     rf.currentTerm,
			PrevLogIndex:   sent,
			PrevLogTerm:    rf.log.At(sent).Term,
			Entries:        rf.log.From(sent + 1),
			LeaderCommitAt: rf.commitAt,
		}
		var reply ReplicateLogReply
		peer := rf.peers[follower]
		termBeforeCall := rf.currentTerm
		rf.mu.Unlock()
		ok := peer.Call("Raft.ReplicateLog", &args, &reply)
		if !ok {
			return
		} // TODO should we retry here?
		rf.mu.Lock()
		if rf.role != LEADER || termBeforeCall != rf.currentTerm {
			rf.mu.Unlock()
			return
		}
		// if failed due to inconsistency, retry with a new index to send
		sent = rf.processReplicateLogReply(&reply)
	}
	rf.mu.Unlock()
	rf.commitWhatsPossible()
}

func (rf *Raft) replicateToAll() {
	rf.mu.Lock()
	if rf.role != LEADER {
		rf.mu.Unlock()
		return
	}
	for i := range len(rf.peers) {
		follower := PeerId(i)
		if follower == rf.me {
			continue
		}
		go func() { rf.replicateTo(follower) }()
	}
	rf.mu.Unlock()
}

// Commit and application logic

func (rf *Raft) commitWhatsPossible() {
	rf.mu.Lock()
	if rf.role != LEADER {
		rf.mu.Unlock()
		return
	}
	latestCommittable := rf.findLatestIndexHavingQuorum()
	if latestCommittable == rf.commitAt {
		rf.mu.Unlock()
		return
	}
	rf.commitAt = latestCommittable
	rf.mu.Unlock()
	rf.applyCommittedEntries()
}

func (rf *Raft) findLatestIndexHavingQuorum() LogIndex {
	// search backwards, because we need to quickly find the latest commit index
	for index := rf.log.LastLoggedIndex(); index > rf.commitAt; index-- {
		if rf.log.At(index).Term != rf.currentTerm {
			continue
		} // wtf, why?

		agreements := 0
		for i := range len(rf.peers) {
			peerId := PeerId(i)
			if peerId == rf.me || rf.replicationTracker.ackedIndex(peerId, index) {
				agreements++
			}
		}
		if agreements > len(rf.peers)/2 {
			return index
		}
	}
	return rf.commitAt
}

func (rf *Raft) applyCommittedEntries() {
	rf.applyChMu.Lock()
	rf.mu.Lock()
	var toSend []raftapi.ApplyMsg
	for rf.lastApplied < rf.commitAt {
		rf.lastApplied++
		toSend = append(toSend, raftapi.ApplyMsg{
			CommandValid: true,
			Command:      rf.log.At(rf.lastApplied).Data,
			CommandIndex: int(rf.lastApplied),
		})
	}
	rf.mu.Unlock()
	if rf.applyCh != nil {
		for _, msg := range toSend {
			rf.applyCh <- msg
		}
	}
	rf.applyChMu.Unlock()
}

// Persistence

func (rf *Raft) persist() {
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.log.From(0))
	rf.persister.Save(w.Bytes(), nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm TermNo
	var votedFor PeerId
	var log []LogEntry[interface{}]
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&log) != nil {
		panic("some crap in storage")
	} else {
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.log = NewLog[interface{}]()
		for _, ent := range log {
			rf.log.Append(ent)
		}
	}
}

func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}

func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	term := rf.currentTerm
	if rf.role != LEADER {
		rf.mu.Unlock()
		return -1, int(term), false
	}

	index := rf.log.LastLoggedIndex() + 1
	rf.log.Append(LogEntry[interface{}]{
		Term: term,
		Data: command,
	})
	rf.persist()
	rf.mu.Unlock()
	rf.replicateToAll()
	return int(index), int(term), true
}

func (rf *Raft) loop() {
	for {
		rf.maybeStartElections()
		rf.replicateToAll()
		rf.ticker.Sleep()
	}
}

func Make(
	peers []*labrpc.ClientEnd,
	me int,
	persister *tester.Persister,
	applyCh chan raftapi.ApplyMsg,
) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = PeerId(me)
	rf.ticker = NewTimer().OfConstantDelayMs(50).OfRandomDelayMs(100)
	rf.electionTimer = NewTimer().OfConstantDelayMs(700).OfRandomDelayMs(500)
	rf.log = NewLog[interface{}]()
	rf.currentTerm = 0
	rf.votedFor = NO_PEER
	rf.role = FOLLOWER
	rf.receivedVotes = NewSet[PeerId]()
	rf.lastApplied = 0
	rf.commitAt = 0
	rf.applyCh = applyCh
	rf.readPersist(persister.ReadRaftState())
	if !rf.log.Has(0) {
		rf.log.Append(LogEntry[interface{}]{})
	}
	rf.electionTimer.WindUp()
	go rf.loop()
	return rf
}
