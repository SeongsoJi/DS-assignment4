package viewservice

import (
	"fmt"
	"net/rpc"
	"sync"
	"time"
)

// [Windows 호환성 패치]
// 전화번호부: Unix 소켓 경로(가짜 주소)를 실제 TCP 주소(진짜 주소)로 매핑합니다.
var (
	// Map: "/var/tmp/..." -> "127.0.0.1:xxxxx"
	addressMap = make(map[string]string)
	mapMu      sync.Mutex
)

// 서버가 켜질 때 자신의 진짜 주소를 등록하는 함수
func registerAddress(fakeName string, realAddress string) {
	mapMu.Lock()
	defer mapMu.Unlock()
	addressMap[fakeName] = realAddress
}

// RPC 호출 함수 (Client가 사용)
func call(srv string, rpcname string, args interface{}, reply interface{}) bool {
	// 1. 전화번호부에서 진짜 주소를 찾습니다.
	mapMu.Lock()
	if realAddr, ok := addressMap[srv]; ok {
		srv = realAddr
	}
	mapMu.Unlock()

	// 2. TCP로 전화를 겁니다.
	c, errx := rpc.Dial("tcp", srv)
	if errx != nil {
		return false
	}
	defer c.Close()

	err := c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}

// -------------------------------------------------------------------
// 아래는 기존 구조체 정의입니다. (변경 없음)
// -------------------------------------------------------------------

type View struct {
	Viewnum uint
	Primary string
	Backup  string
}

// clients should send a Ping RPC this often,
// to tell the viewservice that the client is alive.
const PingInterval = time.Millisecond * 100

// the viewserver will declare a client dead if it misses
// this many Ping RPCs in a row.
const DeadPings = 5

//
// Ping(): called by a primary/backup server to tell the
// view service it is alive, to indicate whether p/b server
// has seen the latest view, and for p/b server to learn
// the latest view.
//
// If Viewnum is zero, the caller is signalling that it is
// alive and could become backup if needed.
//

type PingArgs struct {
	Me      string // "host:port"
	Viewnum uint   // caller's notion of current view #
}

type PingReply struct {
	View View
}

//
// Get(): fetch the current view, without volunteering
// to be a server. mostly for clients of the p/b service,
// and for testing.
//

type GetArgs struct {
}

type GetReply struct {
	View View
}
