package usp_falconcloud

import (
	"context"
	"testing"
	"time"

	"github.com/crowdstrike/gofalcon/falcon"
	"github.com/crowdstrike/gofalcon/falcon/models/streaming_models"
	uspclient "github.com/refractionPOINT/go-uspclient"
	"github.com/refractionPOINT/go-uspclient/protocol"
)

func TestCloudConfig(t *testing.T) {
	for _, c := range []struct {
		cloud string
		want  falcon.CloudType
		ok    bool
	}{
		{"", falcon.CloudAutoDiscover, true},
		{"autodiscover", falcon.CloudAutoDiscover, true},
		{"us-1", falcon.CloudUs1, true},
		{"us-2", falcon.CloudUs2, true},
		{"us-3", falcon.CloudUs3, true},
		{"eu-1", falcon.CloudEu1, true},
		{"us-gov-1", falcon.CloudUsGov1, true},
		{"US-GOV-2", falcon.CloudUsGov2, true},
		{"us-9", 0, false},
	} {
		conf := FalconCloudConfig{ClientId: "id", ClientSecret: "secret", Cloud: c.cloud}
		conf.ClientOptions.Identity.Oid = "00000000-0000-0000-0000-000000000000"
		conf.ClientOptions.Identity.InstallationKey = "key"
		conf.ClientOptions.Platform = "falconcloud"
		conf.ClientOptions.SensorSeedKey = "seed"
		err := conf.Validate()
		if (err == nil) != c.ok {
			t.Errorf("cloud %q: Validate() = %v, want ok=%v", c.cloud, err, c.ok)
			continue
		}
		if c.ok && falcon.Cloud(c.cloud) != c.want {
			t.Errorf("cloud %q: got %v, want %v", c.cloud, falcon.Cloud(c.cloud), c.want)
		}
	}
}

func TestFailedShipStopsConsumingStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := &FalconCloudAdapter{ctx: ctx}
	a.conf.ClientOptions.OnError = func(error) {}
	stream := &falcon.StreamingHandle{Events: make(chan *streaming_models.EventItem, 2)}
	stream.Events <- &streaming_models.EventItem{}
	stream.Events <- &streaming_models.EventItem{}
	calls := 0
	a.consumeStream(stream, time.Time{}, func(*protocol.DataMessage, time.Duration) error {
		calls++
		if calls == 2 {
			cancel()
		}
		return uspclient.ErrorClosed
	})
	if calls != 1 || len(stream.Events) != 1 {
		t.Fatalf("failed Ship consumed later events: calls=%d remaining=%d", calls, len(stream.Events))
	}
}

func TestBufferPressureRetriesSameEvent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a := &FalconCloudAdapter{ctx: ctx, writeTimeout: time.Second}
	a.conf.ClientOptions.OnWarning = func(string) {}
	stream := &falcon.StreamingHandle{Events: make(chan *streaming_models.EventItem, 1)}
	stream.Events <- &streaming_models.EventItem{}
	close(stream.Events)
	calls := 0
	var first *protocol.DataMessage
	a.consumeStream(stream, time.Time{}, func(msg *protocol.DataMessage, timeout time.Duration) error {
		calls++
		if calls == 1 {
			first = msg
			return uspclient.ErrorBufferFull
		}
		if msg != first || timeout != 0 {
			t.Fatal("retry did not retain the original message and wait for admission")
		}
		cancel()
		return nil
	})
	if calls != 2 {
		t.Fatalf("Ship calls = %d, want 2", calls)
	}
}
