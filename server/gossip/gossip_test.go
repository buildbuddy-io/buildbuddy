package gossip_test

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/buildbuddy-io/buildbuddy/server/gossip"
	"github.com/buildbuddy-io/buildbuddy/server/interfaces"
	"github.com/buildbuddy-io/buildbuddy/server/testutil/testport"
	"github.com/buildbuddy-io/buildbuddy/server/util/testing/flags"
	"github.com/hashicorp/serf/serf"
	"github.com/stretchr/testify/require"
)

type testBroker struct {
	onEvent func(eventType serf.EventType, event serf.Event)
}

func (b *testBroker) OnEvent(eventType serf.EventType, event serf.Event) {
	if b.onEvent != nil {
		b.onEvent(eventType, event)
	}
}

func localAddr(t *testing.T) string {
	return fmt.Sprintf("127.0.0.1:%d", testport.FindFree(t))
}

func newGossipManager(t *testing.T, addr string, seeds []string, broker interfaces.GossipListener) *gossip.GossipManager {
	node, err := gossip.NewWithArgs("name-"+addr, addr, seeds)
	require.NoError(t, err)
	require.NotNil(t, node)
	node.AddListener(broker)
	return node
}

func TestDiscovery(t *testing.T) {
	node1Addr := localAddr(t)
	node2Addr := localAddr(t)

	node1 := newGossipManager(t, node1Addr, []string{node2Addr}, &testBroker{})
	defer node1.Shutdown()

	sawNode1 := make(chan struct{})
	doneChecking := false
	eventCB := func(eventType serf.EventType, event serf.Event) {
		if memberEvent, ok := event.(serf.MemberEvent); ok {
			for _, member := range memberEvent.Members {
				if !doneChecking {
					if fmt.Sprintf("%s:%d", member.Addr, member.Port) == node1Addr {
						doneChecking = true
						close(sawNode1)
					}
				}
			}
		}
	}

	node2 := newGossipManager(t, localAddr(t), []string{node1Addr}, &testBroker{onEvent: eventCB})
	defer node2.Shutdown()

	select {
	case <-time.After(10 * time.Second):
		t.Fatalf("Timed out waiting for nodes to discover each other via gossip")
	case <-sawNode1:
		break
	}
}

func TestDiscoveryDifferentSecretKeys(t *testing.T) {
	node1Addr := localAddr(t)
	node2Addr := localAddr(t)

	flags.Set(t, "gossip.secret_key", "8765432187654321")
	node1 := newGossipManager(t, node1Addr, []string{node2Addr}, &testBroker{})
	defer node1.Shutdown()

	sawNode1 := make(chan struct{})
	doneChecking := false
	eventCB := func(eventType serf.EventType, event serf.Event) {
		if memberEvent, ok := event.(serf.MemberEvent); ok {
			for _, member := range memberEvent.Members {
				if !doneChecking {
					if fmt.Sprintf("%s:%d", member.Addr, member.Port) == node1Addr {
						doneChecking = true
						close(sawNode1)
					}
				}
			}
		}
	}

	flags.Set(t, "gossip.secret_key", "1234567812345678")
	node2 := newGossipManager(t, localAddr(t), []string{node1Addr}, &testBroker{onEvent: eventCB})
	defer node2.Shutdown()

	select {
	case <-time.After(1 * time.Second):
		break
	case <-sawNode1:
		t.Fatalf("Timed out waiting for nodes to discover each other via gossip")
	}
}

func TestSendTag(t *testing.T) {
	node1Addr := localAddr(t)
	broker1 := &testBroker{}
	node1 := newGossipManager(t, node1Addr, nil /*=seeds*/, broker1)
	defer node1.Shutdown()

	sawTag := make(chan struct{})
	done := false
	eventCB := func(eventType serf.EventType, event serf.Event) {
		if memberEvent, ok := event.(serf.MemberEvent); ok {
			for _, member := range memberEvent.Members {
				tagVal, ok := member.Tags["testTagName"]
				if ok && tagVal == "testTagValue" && !done {
					close(sawTag)
					done = true
				}
			}
		}
	}

	node2 := newGossipManager(t, localAddr(t), []string{node1Addr}, &testBroker{onEvent: eventCB})
	defer node2.Shutdown()

	err := node1.SetTags(map[string]string{"testTagName": "testTagValue"})
	require.NoError(t, err)

	select {
	case <-time.After(10 * time.Second):
		t.Fatalf("Timed out waiting for tags to be received")
	case <-sawTag:
		break
	}
}

func removeDuplicates(dups []string) []string {
	m := make(map[string]struct{})
	out := make([]string, 0)
	for _, s := range dups {
		if _, ok := m[s]; !ok {
			out = append(out, s)
			m[s] = struct{}{}
		}
	}
	return out
}

func TestUserQuery(t *testing.T) {
	// Increase --gossip.retransmit_mult to 10 from 4 (default) to prevent from
	// flakiness due to broadcast failures.
	flags.Set(t, "gossip.retransmit_mult", 10)
	data := make(map[string][]string, 0)

	addrs := make([]string, 0)
	for i := range 5 {
		addr := localAddr(t)
		addrs = append(addrs, addr)
		for j := range 5 {
			letterByte := string(byte('a' + i*5 + j))
			data[addr] = append(data[addr], letterByte)
		}
	}

	respondErr := make(chan error, 1)
	for i, nodeAddr := range addrs {
		b := &testBroker{
			onEvent: func(eventType serf.EventType, event serf.Event) {
				query, ok := event.(*serf.Query)
				if !ok || query.Name != "letters" {
					return
				}
				if err := query.Respond([]byte(strings.Join(data[nodeAddr], ","))); err != nil {
					select {
					case respondErr <- err:
					default: // The test already has an error to report.
					}
				}
			},
		}
		n := newGossipManager(t, nodeAddr, addrs[:i], b)
		defer n.Shutdown()
	}

	n := newGossipManager(t, localAddr(t), addrs, &testBroker{})
	defer n.Shutdown()
	rsp, err := n.Query("letters", nil, nil)
	require.NoError(t, err)

	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	var receivedLetters []string
	for {
		select {
		case err := <-respondErr:
			require.NoError(t, err, "respond to gossip query")
		case nodeResponse, ok := <-rsp.ResponseCh():
			require.True(t, ok, "query ended before all letters were received: %v", receivedLetters)
			receivedLetters = append(receivedLetters, strings.Split(string(nodeResponse.Payload), ",")...)
			letters := removeDuplicates(receivedLetters)
			sort.Strings(letters)
			if strings.Join(letters, "") == "abcdefghijklmnopqrstuvwxy" {
				return
			}
		case <-timer.C:
			t.Fatalf("Timed out waiting for tags to be received: %+v", receivedLetters)
		}
	}
}

func TestUserEvents(t *testing.T) {
	// Increase --gossip.retransmit_mult to 10 from 4 (default) to prevent from
	// flakiness due to broadcast failures.
	flags.Set(t, "gossip.retransmit_mult", 10)
	addrs := make([]string, 0)
	for range 5 {
		addrs = append(addrs, localAddr(t))
	}
	// map of nodeAddr => received bits
	mu := sync.Mutex{}
	gotData := make(map[string][]string, 0)
	nodes := make([]*gossip.GossipManager, 0)
	for i, nodeAddr := range addrs {
		b := &testBroker{
			onEvent: func(eventType serf.EventType, event serf.Event) {
				if userEvent, ok := event.(serf.UserEvent); ok {
					mu.Lock()
					gotData[nodeAddr] = append(gotData[nodeAddr], string(userEvent.Payload))
					mu.Unlock()
				}
			},
		}
		n := newGossipManager(t, nodeAddr, addrs[:i], b)
		nodes = append(nodes, n)
		defer n.Shutdown()
	}

	for i, n := range nodes {
		for j := range 5 {
			letterByte := byte('a' + i*5 + j)
			if err := n.SendUserEvent("letter", []byte{letterByte}, false); err != nil {
				t.Fatalf("error sending user event: %s", err)
			}
		}
	}

	seenItAll := make(chan struct{})
	go func() {
		done := make(map[string]struct{})
		for {
			for _, addr := range addrs {
				mu.Lock()
				sort.Strings(gotData[addr])
				nodeGot := strings.Join(gotData[addr], "")
				mu.Unlock()
				if nodeGot == "abcdefghijklmnopqrstuvwxy" {
					done[addr] = struct{}{}
				}
			}
			if len(done) == len(addrs) {
				close(seenItAll)
				break
			}
		}
	}()

	select {
	case <-time.After(3 * time.Second):
		t.Fatalf("Timed out waiting for tags to be received: %+v", gotData)
	case <-seenItAll:
		break
	}
}

func TestBidirectionalDiscovery(t *testing.T) {
	node1Addr := localAddr(t)
	node2Addr := localAddr(t)

	sawNode2 := make(chan struct{})
	doneChecking2 := false
	waitForNode2 := func(eventType serf.EventType, event serf.Event) {
		if memberEvent, ok := event.(serf.MemberEvent); ok {
			for _, member := range memberEvent.Members {
				if !doneChecking2 {
					if fmt.Sprintf("%s:%d", member.Addr, member.Port) == node2Addr {
						doneChecking2 = true
						close(sawNode2)
					}
				}
			}
		}
	}

	node1 := newGossipManager(t, node1Addr, []string{node2Addr}, &testBroker{onEvent: waitForNode2})
	defer node1.Shutdown()

	sawNode1 := make(chan struct{})
	doneChecking1 := false
	waitForNode1 := func(eventType serf.EventType, event serf.Event) {
		if memberEvent, ok := event.(serf.MemberEvent); ok {
			for _, member := range memberEvent.Members {
				if !doneChecking1 {
					if fmt.Sprintf("%s:%d", member.Addr, member.Port) == node1Addr {
						doneChecking1 = true
						close(sawNode1)
					}
				}
			}
		}
	}

	node2 := newGossipManager(t, node2Addr, []string{node1Addr}, &testBroker{onEvent: waitForNode1})
	defer node2.Shutdown()

	select {
	case <-time.After(10 * time.Second):
		t.Fatalf("Timed out waiting for node2 to discover node1")
	case <-sawNode1:
		break
	}

	select {
	case <-time.After(10 * time.Second):
		t.Fatalf("Timed out waiting for node1 to discover node2")
	case <-sawNode2:
		break
	}
}
