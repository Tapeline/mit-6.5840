package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	"bytes"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester1"
)

const NONE = -1

type Role int

const (
	LEADER    Role = iota
	CANDIDATE Role = iota
	FOLLOWER  Role = iota
)

type LogEntry struct {
	Index int
	Term  int
	Data  interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	currentTerm   int
	currentLeader int
	votedFor      int
	role          Role

	log         []LogEntry
	lastApplied int

	nextElectionAt int64

	replicationSent  []int
	replicationAcked []int
}

func (rf *Raft) lastEntry() LogEntry {
	return rf.log[len(rf.log)-1]
}

func (rf *Raft) followIfFellBack(incomingTerm int) bool {
	if incomingTerm > rf.currentTerm {
		fmt.Printf("[%d] falls behind (on request vote), now a follower in term %v\n", rf.me, incomingTerm)
		rf.currentTerm = incomingTerm
		rf.role = FOLLOWER
		rf.votedFor = NONE
		rf.windUpElectionTimer()
		return true
	}
	return false
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == LEADER
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.role)
	rf.persister.Save(w.Bytes(), nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if data == nil || len(data) < 1 {
		return
	}
	r := bytes.NewBuffer(data)
	d := labgob.NewDecoder(r)
	var currentTerm int
	var votedFor int
	var role Role
	if d.Decode(&currentTerm) != nil ||
		d.Decode(&votedFor) != nil ||
		d.Decode(&role) != nil {
		panic("Config loading error")
	} else {
		rf.currentTerm = currentTerm
		rf.votedFor = votedFor
		rf.role = role
	}
}

// how many bytes in Raft's persisted log?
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
	rf.mu.Lock()
	defer rf.mu.Unlock()
	// Your code here (3D).

}

type RequestVoteArgs struct {
	Term         int
	Candidate    int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Voter int
	Term  int
	Ok    bool
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	fmt.Printf("[%d] got a vote request %v\n", rf.me, args)

	_ = rf.followIfFellBack(args.Term)

	isCandidateLogOk :=
		args.LastLogTerm > rf.lastEntry().Term ||
			(args.LastLogTerm == rf.lastEntry().Term && args.LastLogIndex >= rf.lastEntry().Index)
	inSameTerm := args.Term == rf.currentTerm
	iCanVote := rf.votedFor == args.Candidate || rf.votedFor == NONE

	if inSameTerm && isCandidateLogOk && iCanVote {
		fmt.Printf("[%d] votes for %d\n", rf.me, args.Candidate)
		rf.votedFor = args.Candidate
		*reply = RequestVoteReply{Voter: rf.me, Term: rf.currentTerm, Ok: true}
		rf.windUpElectionTimer()
	} else {
		fmt.Printf("[%d] dead election, dropping\n", rf.me)
		*reply = RequestVoteReply{Voter: rf.me, Term: rf.currentTerm, Ok: false}
	}
}

func (rf *Raft) windUpElectionTimer() {
	rf.nextElectionAt = time.Now().UnixMilli() + 500 + (rand.Int63() % 300)
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Follower int
	Term     int
	Acked    int
	Ok       bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	rf.followIfFellBack(args.Term)
	if rf.currentTerm == args.Term {
		rf.currentLeader = args.LeaderId
		rf.role = FOLLOWER
	}
	if args.Term >= rf.currentTerm {
		rf.windUpElectionTimer()
	}

	isLogReadyToAccept :=
		rf.currentTerm == args.Term &&
			len(rf.log) > args.PrevLogIndex &&
			(args.PrevLogIndex == 0 || rf.log[args.PrevLogIndex].Term == args.PrevLogTerm)
	if isLogReadyToAccept {
		newLog := rf.log
		// overwrite if inconsistent
		if len(args.Entries) > 0 && rf.lastEntry().Index > args.PrevLogIndex {
			newIndex := min(rf.lastEntry().Index, args.PrevLogIndex+len(args.Entries)) + 1
			newLog = rf.log[:newIndex]
		}
		// append entries
		for _, ent := range args.Entries {
			newLog = append(newLog, LogEntry{Index: len(newLog), Term: ent.Term, Data: ent.Data})
		}
		rf.log = newLog
		for rf.lastApplied <= args.LeaderCommit {
			// TODO apply command
			rf.lastApplied++
		}

		*reply = AppendEntriesReply{
			Term:     rf.currentTerm,
			Follower: rf.me,
			Ok:       true,
			Acked:    args.PrevLogIndex + len(args.Entries),
		}
	} else {
		*reply = AppendEntriesReply{
			Term:     rf.currentTerm,
			Follower: rf.me,
			Ok:       false,
			Acked:    NONE,
		}
	}
}

func (rf *Raft) apply(msg raftapi.ApplyMsg) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

}

func (rf *Raft) resetReplicationTracker() {
	rf.replicationSent = make([]int, len(rf.peers))
	rf.replicationAcked = make([]int, len(rf.peers))
	for i := range len(rf.peers) {
		rf.replicationSent[i] = 0
		rf.replicationAcked[i] = 0
	}
}

func (rf *Raft) replicateToAll() {
	var wg sync.WaitGroup
	for i := range len(rf.peers) {
		if i != rf.me {
			wg.Add(1)
			go func() { defer wg.Done(); rf.replicateTo(i) }()
		}
	}
}

func (rf *Raft) replicateTo(follower int) bool {
	rf.mu.Lock()
	var lastSent LogEntry
	if rf.replicationSent[follower] < 0 || rf.replicationSent[follower] >= len(rf.log) {
		lastSent = LogEntry{Index: 0, Term: 0, Data: nil}
	} else {
		lastSent = rf.log[rf.replicationSent[follower]]
	}
	args := AppendEntriesArgs{
		LeaderId:     rf.me,
		Term:         rf.currentTerm,
		PrevLogIndex: lastSent.Index,
		PrevLogTerm:  lastSent.Term,
		Entries:      rf.log[lastSent.Index+1:],
		LeaderCommit: rf.lastEntry().Index,
	}
	var reply AppendEntriesReply
	if rf.role != LEADER {
		rf.mu.Unlock()
		return false
	}
	rf.mu.Unlock()
	ok := rf.peers[follower].Call("Raft.AppendEntries", &args, &reply)
	rf.mu.Lock()
	if ok {
		if rf.currentTerm == args.Term && rf.role == LEADER {
			if reply.Ok && reply.Acked >= rf.replicationAcked[follower] {
				rf.replicationSent[follower] = reply.Acked
				rf.replicationAcked[follower] = reply.Acked
				rf.mu.Unlock()
				// TODO commit log entries
			} else if rf.replicationSent[follower] > 0 {
				// decrease, must send more full log
				rf.replicationSent[follower]--
				// future me: rewrite this into a loop
				rf.mu.Unlock()
				rf.replicateTo(follower)
			} else {
				rf.mu.Unlock()
			}
		} else {
			rf.mu.Unlock()
		}
		rf.mu.Lock()
		rf.followIfFellBack(reply.Term)
		rf.mu.Unlock()
	} else {
		rf.mu.Unlock()
	}
	return ok
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != LEADER {
		return -1, -1, false
	}

	return 0, 0, rf.role == LEADER
}

func (rf *Raft) broadcast(command interface{}) {
	if rf.role != LEADER {
		// forward to leader
		return
	}
	rf.log = append(rf.log, LogEntry{len(rf.log), rf.currentTerm, command})
	rf.replicationSent[rf.me] = rf.lastEntry().Index
	rf.replicationAcked[rf.me] = rf.lastEntry().Index
	rf.replicateToAll()
}

func (rf *Raft) ticker() {
	for {
		ms := 50 + (rand.Int63() % 200)
		time.Sleep(time.Duration(ms) * time.Millisecond)
		now := time.Now().UnixMilli()
		rf.mu.Lock()
		if rf.role != LEADER && now >= rf.nextElectionAt {
			// initiate myself as a candidate
			fmt.Printf("[%d] initiates elections\n", rf.me)
			rf.windUpElectionTimer()
			rf.role = CANDIDATE
			rf.currentTerm++
			rf.votedFor = rf.me
			votedForMe := MakeIntSet()
			votedForMe.Add(rf.me)

			// collect votes
			args := RequestVoteArgs{
				Term:         rf.currentTerm,
				Candidate:    rf.me,
				LastLogIndex: rf.lastEntry().Index,
				LastLogTerm:  rf.lastEntry().Term,
			}
			var wg sync.WaitGroup
			for i := range len(rf.peers) {
				if i == rf.me {
					continue
				}
				if rf.role != CANDIDATE {
					break
				}

				wg.Add(1)
				go func() {
					defer wg.Done()
					var reply RequestVoteReply
					ok := rf.sendRequestVote(i, &args, &reply)

					rf.mu.Lock()
					if ok {
						rf.followIfFellBack(reply.Term)
						if reply.Ok {
							votedForMe.Add(reply.Voter)
							fmt.Printf("[%d] got a vote from %d\n", rf.me, reply.Voter)
						}
					}
					iStillCanBePromoted := rf.role == CANDIDATE && rf.currentTerm == args.Term
					if votedForMe.Len() > len(rf.peers)/2 && iStillCanBePromoted {
						rf.role = LEADER
						fmt.Printf("[%d] promoted myself as a leader\n", rf.me)
						rf.resetReplicationTracker()
						rf.replicateToAll()
					}
					rf.mu.Unlock()
				}()
			}
			rf.mu.Unlock()
			wg.Wait()
		} else if rf.role == LEADER {
			rf.mu.Unlock()
			rf.replicateToAll()
		} else {
			rf.mu.Unlock()
		}
	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.role = FOLLOWER
	rf.log = []LogEntry{{Index: 0, Term: 0, Data: nil}}

	// Your initialization code here (3A, 3B, 3C).

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	rf.windUpElectionTimer()
	go rf.ticker()

	return rf
}
