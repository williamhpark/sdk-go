package grpc

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pbv1 "open-cluster-management.io/sdk-go/pkg/cloudevents/generic/options/grpc/protobuf/v1"
	cetypes "open-cluster-management.io/sdk-go/pkg/cloudevents/generic/types"
)

var stuckTestDataType = cetypes.CloudEventsDataType{Group: "test", Version: "v1", Resource: "tests"}

func newStuckTestEvent(t *testing.T, clusterName string) *cloudevents.Event {
	t.Helper()
	evt := cetypes.NewEventBuilder("test", cetypes.CloudEventsType{
		CloudEventsDataType: stuckTestDataType,
		SubResource:         cetypes.SubResourceSpec,
		Action:              cetypes.UpdateRequestAction,
	}).WithResourceID("id").WithClusterName(clusterName).NewEvent()
	if err := evt.SetData(cloudevents.TextPlain, strings.Repeat("x", 16*1024)); err != nil {
		t.Fatal(err)
	}
	return &evt
}

func waitForSubscribers(t *testing.T, broker *GRPCBroker, names ...string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !broker.Subscribers().HasAll(names...) {
		if time.Now().After(deadline) {
			t.Fatalf("expected subscribers %v, got %v", names, broker.Subscribers().UnsortedList())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestStuckSubscriberDoesNotBlockOthers(t *testing.T) {
	broker := NewGRPCBroker(NewBrokerOptions())
	broker.sendTimeout = 200 * time.Millisecond

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pbv1.RegisterCloudEventServiceServer(server, broker)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	subscribe := func(clusterName string) pbv1.CloudEventService_SubscribeClient {
		conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		stream, err := pbv1.NewCloudEventServiceClient(conn).Subscribe(ctx, &pbv1.SubscriptionRequest{
			ClusterName: clusterName,
			DataType:    stuckTestDataType.String(),
		})
		if err != nil {
			t.Fatal(err)
		}
		return stream
	}

	// The stuck client stays connected but never calls Recv.
	stuck := subscribe("stuck")
	healthy := subscribe("healthy")
	waitForSubscribers(t, broker, "stuck", "healthy")

	received := make(chan error, 1)
	go func() {
		_, err := healthy.Recv()
		received <- err
	}()

	stuckEvent, healthyEvent := newStuckTestEvent(t, "stuck"), newStuckTestEvent(t, "healthy")
	// Informers call event handlers one at a time, so one goroutine delivers the events of every cluster.
	go func() {
		for range 3 * defaultEventQueueSize {
			_ = broker.HandleEvent(ctx, stuckEvent)
		}
		_ = broker.HandleEvent(ctx, healthyEvent)
	}()

	select {
	case err := <-received:
		if err != nil {
			t.Fatalf("healthy subscriber failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("healthy subscriber received nothing while another subscriber was stuck")
	}

	for {
		if _, err := stuck.Recv(); err != nil {
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("expected the stuck stream to end with Unavailable, got %v", err)
			}
			break
		}
	}
	if broker.Subscribers().Has("stuck") {
		t.Error("stuck subscriber is still registered")
	}
}

func TestSlowSubscriberReceivesEveryEvent(t *testing.T) {
	broker := NewGRPCBroker(&BrokerOptions{HeartbeatDisabled: true, EventQueueSize: 1})
	server := &delayedSendServer{mockSubscribeServer: newMockSubscribeServer(), delay: 5 * time.Millisecond}
	defer server.Close()
	go func() {
		_ = broker.Subscribe(&pbv1.SubscriptionRequest{
			ClusterName: "slow",
			DataType:    stuckTestDataType.String(),
		}, server)
	}()
	waitForSubscribers(t, broker, "slow")

	const count = 50
	evt := newStuckTestEvent(t, "slow")
	for range count {
		if err := broker.HandleEvent(context.Background(), evt); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(server.GetEvents()) < count {
		if time.Now().After(deadline) {
			t.Fatalf("expected %d events, got %d", count, len(server.GetEvents()))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type delayedSendServer struct {
	*mockSubscribeServer
	delay time.Duration
}

func (s *delayedSendServer) Send(evt *pbv1.CloudEvent) error {
	time.Sleep(s.delay)
	return s.mockSubscribeServer.Send(evt)
}
