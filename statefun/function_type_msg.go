package statefun

import (
	"sync"

	"github.com/foliagecp/easyjson"

	sfPlugins "github.com/foliagecp/sdk/statefun/plugins"
)

type HandlerMsgRefusalType int

type RefuseCallbackAction = func(skipForever bool)
type RequestCallbackAction = func(data *easyjson.JSON)
type AckCallbackAction = func(ack bool)

type FunctionTypeMsg struct {
	Caller          *sfPlugins.StatefunAddress
	Payload         *easyjson.JSON
	Options         *easyjson.JSON
	TraceContext    *easyjson.JSON
	RefusalCallback RefuseCallbackAction
	RequestCallback RequestCallbackAction
	AckCallback     AckCallbackAction

	// taken, when set, is marked once a worker starts the message or the
	// pool drops it: the goroutine that dispatched it from the waiting line
	// of its id waits for that before it dispatches the next one.
	taken *msgTaken
}

type msgTaken struct {
	once sync.Once
	ch   chan struct{}
}

func newMsgTaken() *msgTaken { return &msgTaken{ch: make(chan struct{})} }

// markTaken is safe on a message without a mark and on one marked before.
func (m FunctionTypeMsg) markTaken() {
	if m.taken != nil {
		m.taken.once.Do(func() { close(m.taken.ch) })
	}
}
