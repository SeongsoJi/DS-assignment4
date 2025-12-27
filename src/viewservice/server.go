package viewservice

import (
	"fmt"
	"log"
	"net"
	"net/rpc"
	"sync"
	"sync/atomic"
	"time"
)

// import "os"

type ViewServer struct {
	mu       sync.Mutex
	l        net.Listener
	dead     int32 // for testing
	rpccount int32 // for testing
	me       string

	// Your declarations here.
	currView             View                 // keeps track of current view
	pingTimeMap          map[string]time.Time // keeps track of most recent time VS heard ping from each server
	primaryAckedCurrView bool                 // keeps track of whether primary has ACKed the current view
	idleServer           string               // keeps track of any idle servers
}

// server Ping RPC handler.
func (vs *ViewServer) Ping(args *PingArgs, reply *PingReply) error {
	vs.mu.Lock()
	defer vs.mu.Unlock()

	server := args.Me
	viewNum := args.Viewnum

	// 1. Update ping times for current server
	vs.pingTimeMap[server] = time.Now()

	// Handle ACK from Primary
	if server == vs.currView.Primary {
		// If Primary restarts (Ping(0)) while we have a stable view, treat as crash
		if viewNum == 0 && vs.primaryAckedCurrView {
			if vs.currView.Backup != "" {
				vs.currView.Primary = vs.currView.Backup
				vs.currView.Backup = ""
				vs.currView.Viewnum++
				vs.primaryAckedCurrView = false
			}
		} else if viewNum == vs.currView.Viewnum {
			vs.primaryAckedCurrView = true
		}
	} else if server == vs.currView.Backup {
		// If Backup restarts (Ping(0)), remove it
		if viewNum == 0 && vs.primaryAckedCurrView {
			vs.currView.Backup = ""
			vs.currView.Viewnum++
			vs.primaryAckedCurrView = false
		}
	} else {
		// Keep track of idle server
		vs.idleServer = server
	}

	// 2. Update view and/or idle server if reboot or new server, or ACK the current view

	// Case 0: Initial Start
	if vs.currView.Viewnum == 0 {
		vs.currView.Primary = server
		vs.currView.Viewnum = 1
		vs.primaryAckedCurrView = false
		// [버그 수정] S1이 Primary가 되었으니, 혹시 idleServer에 S1이 있다면 지워야 함.
		if vs.idleServer == server {
			vs.idleServer = ""
		}

	} else if vs.primaryAckedCurrView {
		// Only change view if the current view is ACKed by Primary

		// Case: Need a Backup?
		// [버그 수정] idleServer가 Primary와 같은 경우 승급시키지 않도록 조건 추가 (&& vs.idleServer != vs.currView.Primary)
		if vs.currView.Backup == "" && vs.idleServer != "" && vs.idleServer != vs.currView.Primary {
			// Promote Idle to Backup
			vs.currView.Backup = vs.idleServer
			vs.currView.Viewnum++
			vs.primaryAckedCurrView = false
			vs.idleServer = "" // consumed
		}
	}

	reply.View = vs.currView
	return nil
}

// server Get() RPC handler.
func (vs *ViewServer) Get(args *GetArgs, reply *GetReply) error {
	vs.mu.Lock()
	defer vs.mu.Unlock()

	reply.View = vs.currView

	return nil
}

// tick() is called once per PingInterval; it should notice
// if servers have died or recovered, and change the view
// accordingly.
func (vs *ViewServer) tick() {
	vs.mu.Lock()
	defer vs.mu.Unlock()

	now := time.Now()
	changed := false

	// 1. Check Idle Server death
	if vs.idleServer != "" && now.Sub(vs.pingTimeMap[vs.idleServer]) > DeadPings*PingInterval {
		vs.idleServer = ""
	}

	// 2. Check Primary death
	if vs.currView.Primary != "" && now.Sub(vs.pingTimeMap[vs.currView.Primary]) > DeadPings*PingInterval {
		// Primary is dead. Can we promote Backup?
		if vs.primaryAckedCurrView && vs.currView.Backup != "" {
			vs.currView.Primary = vs.currView.Backup
			vs.currView.Backup = ""
			vs.currView.Viewnum++
			vs.primaryAckedCurrView = false
			changed = true
		}
	}

	// 3. Check Backup death
	if !changed && vs.currView.Backup != "" && now.Sub(vs.pingTimeMap[vs.currView.Backup]) > DeadPings*PingInterval {
		if vs.primaryAckedCurrView {
			vs.currView.Backup = ""
			vs.currView.Viewnum++
			vs.primaryAckedCurrView = false
			changed = true
		}
	}

	// 4. If we lost Backup (due to death or promotion), try to fill from Idle immediately
	// [버그 수정] 여기서도 idleServer가 Primary와 겹치지 않는지 확인
	if vs.primaryAckedCurrView && vs.currView.Backup == "" && vs.idleServer != "" && vs.idleServer != vs.currView.Primary {
		vs.currView.Backup = vs.idleServer
		vs.currView.Viewnum++
		vs.primaryAckedCurrView = false
		vs.idleServer = ""
	}
}

// tell the server to shut itself down.
// for testing.
// please don't change these two functions.
func (vs *ViewServer) Kill() {
	atomic.StoreInt32(&vs.dead, 1)
	vs.l.Close()
}

// has this server been asked to shut down?
func (vs *ViewServer) isdead() bool {
	return atomic.LoadInt32(&vs.dead) != 0
}

// please don't change this function.
func (vs *ViewServer) GetRPCCount() int32 {
	return atomic.LoadInt32(&vs.rpccount)
}

func StartServer(me string) *ViewServer {
	vs := new(ViewServer)
	vs.me = me
	// Your vs.* initializations here.
	vs.currView = View{Viewnum: 0, Primary: "", Backup: ""}
	vs.pingTimeMap = make(map[string]time.Time)
	vs.primaryAckedCurrView = false
	vs.idleServer = ""

	// tell net/rpc about our RPC server and handlers.
	rpcs := rpc.NewServer()
	rpcs.Register(vs)

	// prepare to receive connections from clients.
	// change "unix" to "tcp" to use over a network.

	// [Window 호환성 패치 & 주소 등록]
	originalMe := me

	// os.Remove(vs.me) // TCP에선 불필요
	l, e := net.Listen("tcp", vs.me)

	// 윈도우에서 유닉스 경로 바인딩 에러 시 자동 포트 할당
	if e != nil {
		l, e = net.Listen("tcp", "127.0.0.1:0")
		if e == nil {
			vs.me = l.Addr().String()
		}
	}

	if e != nil {
		log.Fatal("listen error: ", e)
	}
	vs.l = l

	// [중요] 전화번호부에 등록 (common.go의 map에 등록)
	registerAddress(originalMe, vs.me)

	// please don't change any of the following code,
	// or do anything to subvert it.

	// create a thread to accept RPC connections from clients.
	go func() {
		for vs.isdead() == false {
			conn, err := vs.l.Accept()
			if err == nil && vs.isdead() == false {
				atomic.AddInt32(&vs.rpccount, 1)
				go rpcs.ServeConn(conn)
			} else if err == nil {
				conn.Close()
			}
			if err != nil && vs.isdead() == false {
				fmt.Printf("ViewServer(%v) accept: %v\n", me, err.Error())
				vs.Kill()
			}
		}
	}()

	// create a thread to call tick() periodically.
	go func() {
		for vs.isdead() == false {
			vs.tick()
			time.Sleep(PingInterval)
		}
	}()

	return vs
}
