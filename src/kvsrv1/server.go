package kvsrv

import (
	"log"
	"sync"

	"6.5840/kvsrv1/rpc"
	"6.5840/labrpc"
	"6.5840/tester1"
)

const Debug = false

func DPrintf(format string, a ...interface{}) (n int, err error) {
	if Debug {
		log.Printf(format, a...)
	}
	return
}

type entry struct {
	value string
	version rpc.Tversion
}


type KVServer struct {
	mu sync.Mutex

	kv map[string]entry
}

func MakeKVServer() *KVServer {
	kv := &KVServer{}
	kv.kv = make(map[string]entry)
	return kv
}

func (kv *KVServer) Get(args *rpc.GetArgs, reply *rpc.GetReply) {
	kv.mu.Lock(); defer kv.mu.Unlock()
	ent, ok := kv.kv[args.Key];
	if !ok {
		reply.Err = rpc.ErrNoKey
	} else {
		reply.Version = ent.version;
		reply.Value = ent.value;
		reply.Err = rpc.OK
	}
}

func (kv *KVServer) Put(args *rpc.PutArgs, reply *rpc.PutReply) {
	kv.mu.Lock(); defer kv.mu.Unlock()
	ent, ok := kv.kv[args.Key];
	if !ok {
		if args.Version == 0 {
			kv.kv[args.Key] = entry{version: 1, value: args.Value}
			reply.Err = rpc.OK
		} else {
			reply.Err = rpc.ErrNoKey
		}
	} else {
		if args.Version == ent.version {
			kv.kv[args.Key] = entry{version: ent.version + 1, value: args.Value}
			reply.Err = rpc.OK
		} else {
			reply.Err = rpc.ErrVersion
		}
	}
}	



// You can ignore all arguments; they are for replicated KVservers
func StartKVServer(tc *tester.TesterClnt, ends []*labrpc.ClientEnd, gid tester.Tgid, srv int, persister *tester.Persister) []any {
	kv := MakeKVServer()
	return []any{kv}
}
