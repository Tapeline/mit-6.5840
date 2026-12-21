package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.


import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
	"fmt"
	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	"6.5840/tester1"
)

const NONE = -1

type Role int

const (
	LEADER Role = iota
	CANDIDATE Role = iota
	FOLLOWER Role = iota
)

type LogEntry struct {
	index int
	term int
	data interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	currentTerm int
	votedFor int
	role Role
	log []LogEntry
	lastLogIndex int
	lastLogTerm int
	lastApplied int

	lastBeat int64
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock(); defer rf.mu.Unlock()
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
	rf.mu.Lock(); defer rf.mu.Unlock()
	w := new(bytes.Buffer)
	e := labgob.NewEncoder(w)
	e.Encode(rf.currentTerm)
	e.Encode(rf.votedFor)
	e.Encode(rf.role)
	rf.persister.Save(w.Bytes(), nil)
}


// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	rf.mu.Lock(); defer rf.mu.Unlock()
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
	rf.mu.Lock(); defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}


// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock(); defer rf.mu.Unlock()
	// Your code here (3D).

}

type RequestVoteArgs struct {
	Term int
	Candidate int
	LastLogIndex int
	LastLogTerm int
}

type RequestVoteReply struct {
	Term int
	Ok bool
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock(); defer rf.mu.Unlock()			
	fmt.Printf("[%d] got a vote request ", rf.me)
	fmt.Println(args)
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.role = FOLLOWER
		rf.votedFor = NONE
	}
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm { 
		reply.Ok = false
		fmt.Printf("[%d] dead election, dropping\n", rf.me)
		return
	}
	if (rf.votedFor == NONE || rf.votedFor == args.Candidate) && rf.lastLogIndex <= args.LastLogIndex && rf.lastLogTerm <= args.LastLogTerm {
		rf.votedFor = args.Candidate
		reply.Ok = true
		fmt.Printf("[%d] voted for %d\n", rf.me, rf.votedFor)
		return
	}
}

type AppendEntriesArgs struct {
	Term int
	LeaderId int
	PrevLogIndex int
	PrevLogTerm int
	Entries []interface{}
	LeaderCommit int 
}

type AppendEntriesReply struct {
	Term int
	Ok bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock(); defer rf.mu.Unlock()
	rf.lastBeat = time.Now().UnixMilli()
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		reply.Ok = false
		return
	}
	if args.PrevLogIndex < 0 || args.PrevLogIndex >= len(rf.log) { 
		reply.Ok = false
		return
	}
	if rf.log[args.PrevLogIndex].term != args.PrevLogTerm {
		reply.Ok = false
		return
	}
	newLog := rf.log[:args.PrevLogIndex + 1]
	rf.lastLogIndex = args.PrevLogIndex + 1
	for _, ent := range args.Entries {
		newLog = append(newLog, LogEntry{index: rf.lastLogIndex, term: args.Term, data: ent})
		rf.lastLogIndex++
	}
	rf.log = newLog
	rf.lastLogTerm = args.Term
	if args.LeaderCommit > rf.lastLogIndex {
		rf.lastLogIndex = min(args.LeaderCommit, rf.lastLogIndex)
	}
	reply.Ok = true
	reply.Term = rf.currentTerm
}

func (rf *Raft) apply(msg raftapi.ApplyMsg) {
	rf.mu.Lock(); defer rf.mu.Unlock()
	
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
	rf.mu.Lock(); defer rf.mu.Unlock()
	if rf.role != LEADER { return -1, -1, false }


	return 0,0,rf.role ==LEADER
}

func (rf *Raft) ticker() {
	for true {
		now := time.Now().UnixMilli()
		rf.mu.Lock()
		if rf.role != LEADER && now - rf.lastBeat > 1000 {
			// begin election
			rf.lastBeat = now
			fmt.Printf("%d initiates elections\n", rf.me)
			rf.role = CANDIDATE
			rf.currentTerm++
			rf.votedFor = rf.me
			args := RequestVoteArgs{Term: rf.currentTerm, Candidate: rf.me, LastLogIndex: rf.lastLogIndex, LastLogTerm: rf.lastLogTerm}
			var wg sync.WaitGroup
			var votedForMe atomic.Int64
			votedForMe.Add(1) 
			for i := range len(rf.peers) {
				if i == rf.me { continue }
				wg.Add(1)
				go func() {
					defer wg.Done()
					var reply RequestVoteReply
					ok := rf.sendRequestVote(i, &args, &reply)
					if ok && reply.Ok { 
						votedForMe.Add(1) 
						fmt.Printf("[%d] got a vote from %d\n", rf.me, i)
					}
					rf.mu.Lock()
					if ok && reply.Term > rf.currentTerm {
						rf.currentTerm = reply.Term
						rf.role = FOLLOWER
					}
					if votedForMe.Load() > int64(len(rf.peers) / 2) && rf.role == CANDIDATE && rf.currentTerm == args.Term {
						rf.role = LEADER
						fmt.Printf("[%d] promoted myself as a leader\n", rf.me)
					}
					rf.mu.Unlock()
				}()
			} 
			rf.mu.Unlock()
			wg.Wait()
		} else {
			rf.mu.Unlock()
		}
		ms := 50 + (rand.Int63() % 300)
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
}

func (rf *Raft) heartbeat() {
	for {
		rf.mu.Lock()
		if rf.role == LEADER {
			var wg sync.WaitGroup
			for i := range len(rf.peers) {
				wg.Add(1)
				args := AppendEntriesArgs{
					Term: rf.currentTerm, 
					Entries: []interface{}{}, 
					PrevLogIndex: rf.lastLogIndex,
					PrevLogTerm: rf.lastLogTerm,
					LeaderCommit: rf.lastLogIndex, 
				}
				go func() {
					defer wg.Done()
					var reply AppendEntriesReply
					ok := rf.peers[i].Call("Raft.AppendEntries", &args, &reply)
					rf.mu.Lock()
					if ok && reply.Term > rf.currentTerm {
						rf.currentTerm = reply.Term
						rf.role = FOLLOWER
					}
					rf.mu.Unlock()
				}()
			}
			rf.mu.Unlock()
			wg.Wait()
		} else {
			rf.mu.Unlock()
		}
		time.Sleep(time.Duration(200) * time.Millisecond)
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
	rf.log = []LogEntry{{index: 0, term: 0, data: nil}}

	// Your initialization code here (3A, 3B, 3C).

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.heartbeat()

	return rf
}
