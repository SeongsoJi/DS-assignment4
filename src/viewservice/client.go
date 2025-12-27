package viewservice

// import "net/rpc" // call 함수가 사라져서 더 이상 직접 안 씁니다.
import "fmt"

type Clerk struct {
	me     string // "host:port"
	server string // "host:port"
}

func MakeClerk(me string, server string) *Clerk {
	ck := new(Clerk)
	ck.me = me
	ck.server = server
	return ck
}

//
// call() is no longer here!
// It has been moved to common.go to handle Windows/Unix compatibility.
//

func (ck *Clerk) Ping(viewnum uint) (View, error) {
	args := &PingArgs{}
	args.Me = ck.me
	args.Viewnum = viewnum
	var reply PingReply

	// common.go에 있는 call 함수를 사용합니다.
	ok := call(ck.server, "ViewServer.Ping", args, &reply)
	if ok == false {
		return View{}, fmt.Errorf("Ping(%v) failed", viewnum)
	}

	return reply.View, nil
}

func (ck *Clerk) Get() (View, bool) {
	args := &GetArgs{}
	var reply GetReply

	// common.go에 있는 call 함수를 사용합니다.
	ok := call(ck.server, "ViewServer.Get", args, &reply)
	if ok == false {
		return View{}, false
	}

	return reply.View, true
}

func (ck *Clerk) Primary() string {
	v, ok := ck.Get()
	if ok {
		return v.Primary
	}
	return ""
}
